package slogkit

import (
	"context"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/url"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

// Output keys.
const (
	// LevelKey is the key of the level of a record.
	LevelKey = "level"
	// TimeKey is the key of the time of a record, in seconds since the epoch.
	TimeKey = "ts"
	// CallerKey is the key of the "dir/file.go:line" that logged the record.
	CallerKey = "caller"
	// MessageKey is the key of the message of a record.
	MessageKey = "msg"
	// ErrorKey is the key of the attribute made by [Err].
	ErrorKey = "error"
	// TraceIDKey and SpanIDKey are the keys of the trace and span IDs that the handler adds to a record logged with
	// the context of a valid span, unless the logger or the record already has a TraceIDKey attribute.
	TraceIDKey = "trace_id"
	SpanIDKey  = "span_id"
)

const (
	// FormatJSON writes one JSON object per line.
	FormatJSON Format = iota
	// FormatLogfmt writes one line of key=value pairs per record.
	FormatLogfmt
)

const (
	hexDigits     = "0123456789abcdef"
	initialBuffer = 512
	// maxPooledBuffer is the size above which a buffer is not given back to the pool.
	maxPooledBuffer = 16 << 10
	nanosPerSecond  = float64(time.Second)
	asciiControl    = 0x20
	base10          = 10
	floatBits       = 64
	// callerPathElements is the number of trailing path elements of the caller file that are logged.
	callerPathElements = 2
)

// Format is an output format of the handler.
type Format int32

// core is what the handlers derived from each other (With, WithGroup) share.
type core struct {
	out io.Writer
	// urls is the marshalers of the URLs inside a logged struct, built once.
	urls *json.Marshalers
	// pool is the one sync.Pool that non-test code may have: it holds a log-line buffer of at most
	// maxPooledBuffer bytes that Handle takes and returns inside itself. What stays in it until the next line
	// overwrites it is the last log line, which is already in the log: no request body or evaluation context is.
	// Handle takes and returns each buffer inside itself and the pool holds only the last log line, see the comment above.
	pool sync.Pool //nolint:forbidigo // reason in the comment above
	// sites caches the call site (a string) of each program counter (a uintptr), see callSite.
	sites  sync.Map
	level  slog.LevelVar
	mu     sync.Mutex
	format atomic.Int32
}

// handler is a [slog.Handler] writing the records in the format of the former zap based logger: the JSON
// keys level, ts, caller and msg, then the attributes, or the logfmt pairs ts, level, caller, msg. It does not
// allocate for the records of the usual attribute kinds.
type handler struct {
	core   *core
	prefix string
	attrs  []slog.Attr
	// hasTrace is true when attrs already holds the trace ID (a request logger has it): the handler adds none then.
	hasTrace bool
}

func newCore(out io.Writer) *core {
	loggerCore := &core{out: out, urls: nestedURLs()}
	loggerCore.pool.New = func() any {
		b := make([]byte, 0, initialBuffer)

		return &b
	}

	return loggerCore
}

func (h *handler) Enabled(_ context.Context, l slog.Level) bool {
	return l >= h.core.level.Level()
}

func (h *handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(attrs) == 0 {
		return h
	}

	merged := make([]slog.Attr, 0, len(h.attrs)+len(attrs))

	merged = append(merged, h.attrs...)
	for _, a := range attrs {
		merged = appendPrefixed(merged, h.prefix, a)
	}

	return &handler{
		core:     h.core,
		prefix:   h.prefix,
		attrs:    merged,
		hasTrace: h.hasTrace || h.prefix == "" && hasKey(attrs, TraceIDKey),
	}
}

// hasKey reports whether the attributes (and the groups without a key, which the output inlines, after the values that
// resolve to a group) hold key at the top level.
func hasKey(attrs []slog.Attr, key string) bool {
	for _, attr := range attrs {
		if attr.Key == key {
			return true
		}

		value := attr.Value.Resolve()
		if attr.Key == "" && value.Kind() == slog.KindGroup && hasKey(value.Group(), key) {
			return true
		}
	}

	return false
}

// appendPrefixed adds an attribute given under a group to attrs, with its dotted name, as log/slog does: an empty
// attribute and a group with no attribute are dropped, and the attributes of a group with no key are inlined (each
// gets the prefix), never given the prefix as a key of their own.
func appendPrefixed(attrs []slog.Attr, prefix string, attr slog.Attr) []slog.Attr {
	if prefix == "" {
		return append(attrs, attr)
	}

	attr.Value = attr.Value.Resolve()
	if attr.Equal(slog.Attr{}) {
		return attrs
	}

	if attr.Value.Kind() == slog.KindGroup {
		group := attr.Value.Group()
		if len(group) == 0 {
			return attrs
		}

		if attr.Key == "" {
			for _, inner := range group {
				attrs = appendPrefixed(attrs, prefix, inner)
			}

			return attrs
		}
	}

	attr.Key = prefix + attr.Key

	return append(attrs, attr)
}

func (h *handler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}

	return &handler{core: h.core, prefix: h.prefix + name + ".", attrs: h.attrs, hasTrace: h.hasTrace}
}

//nolint:gocritic // hugeParam: signature fixed by log/slog.Handler
func (h *handler) Handle(ctx context.Context, r slog.Record) error {
	//nolint:errcheck // pool New returns *[]byte or nil is handled on next line
	bufPtr, _ := h.core.pool.Get().(*[]byte)
	buf := (*bufPtr)[:0]
	isJSON := Format(h.core.format.Load()) == FormatJSON

	if isJSON {
		buf = append(buf, `{"level":"`...)
		buf = append(buf, levelName(r.Level)...)
		buf = append(buf, `","ts":`...)
		buf = appendSeconds(buf, r.Time)
	} else {
		buf = append(buf, "ts="...)
		buf = appendSeconds(buf, r.Time)
		buf = append(buf, " level="...)
		buf = append(buf, levelName(r.Level)...)
	}

	if r.PC != 0 {
		buf = h.core.appendCaller(buf, isJSON, r.PC)
	}

	buf = appendKey(buf, isJSON, MessageKey)
	buf = appendString(buf, isJSON, r.Message)

	for _, a := range h.attrs {
		buf = h.core.appendAttr(buf, isJSON, "", a, nil)
	}

	// the trace IDs are added after the attributes, unless the record has them: the attributes are walked once, and the
	// walk tells whether a top-level one is the trace ID, so a value that resolves is resolved once
	spanCtx := h.spanContext(ctx)
	traceSeen := false
	seen := &traceSeen

	if !spanCtx.IsValid() || h.prefix != "" {
		seen = nil
	}

	r.Attrs(func(a slog.Attr) bool {
		buf = h.core.appendAttr(buf, isJSON, h.prefix, a, seen)

		return true
	})

	if spanCtx.IsValid() && !traceSeen {
		buf = appendTraceIDs(buf, isJSON, spanCtx)
	}

	if isJSON {
		buf = append(buf, '}')
	}

	buf = append(buf, '\n')

	err := h.core.write(buf)

	if cap(buf) <= maxPooledBuffer {
		*bufPtr = buf
		h.core.pool.Put(bufPtr)
	}

	if err != nil {
		return fmt.Errorf("write log line: %w", err)
	}

	return nil
}

// write serializes output under c.mu and always unlocks even if the writer panics.
func (c *core) write(buf []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	_, err := c.out.Write(buf)
	if err != nil {
		return fmt.Errorf("write log line: %w", err)
	}

	return nil
}

// spanContext returns the span context whose IDs the line gets: the one of ctx, and none for a logger that has the IDs
// already (the logger of a request) or a call without a context.
func (h *handler) spanContext(ctx context.Context) trace.SpanContext {
	if h.hasTrace || ctx == nil {
		return trace.SpanContext{}
	}

	return trace.SpanContextFromContext(ctx)
}

// appendTraceIDs adds the trace and span IDs of the span, so that every line logged with the context of a span (a
// request, a background pass) has them.
func appendTraceIDs(buf []byte, isJSON bool, spanCtx trace.SpanContext) []byte {
	traceID, spanID := spanCtx.TraceID(), spanCtx.SpanID()
	buf = appendHexAttr(buf, isJSON, TraceIDKey, traceID[:])

	return appendHexAttr(buf, isJSON, SpanIDKey, spanID[:])
}

// appendHexAttr adds an attribute whose value is the lowercase hexadecimal text of id: the text of an ID has nothing to
// escape or quote, and it is written into the line with no string made for it.
func appendHexAttr(buf []byte, isJSON bool, key string, id []byte) []byte {
	buf = appendKey(buf, isJSON, key)

	if isJSON {
		buf = append(buf, '"')
	}

	buf = hex.AppendEncode(buf, id)

	if isJSON {
		buf = append(buf, '"')
	}

	return buf
}

func appendSeconds(buf []byte, t time.Time) []byte {
	return strconv.AppendFloat(buf, float64(t.UnixNano())/nanosPerSecond, 'f', -1, floatBits)
}

// appendCaller adds the "dir/file.go:line" of the program counter.
func (c *core) appendCaller(buf []byte, isJSON bool, pc uintptr) []byte {
	site := c.callSite(pc)
	if site == "" {
		return buf
	}

	buf = appendKey(buf, isJSON, CallerKey)
	if isJSON {
		buf = append(buf, '"')
	}

	buf = appendEscaped(buf, site)
	if isJSON {
		buf = append(buf, '"')
	}

	return buf
}

// callSite returns the "dir/file.go:line" of a program counter. The program counter is a return address that may
// stand for inlined calls, only [runtime.CallersFrames] resolves it exactly, and it allocates: the result is
// kept per program counter (there is one per call site), so the logging path does not allocate after the first
// record of a call site.
func (c *core) callSite(callerPC uintptr) string {
	if cached, ok := c.sites.Load(callerPC); ok {
		//nolint:errcheck // cache miss yields empty string and recomputes
		site, _ := cached.(string)

		return site
	}

	var site string

	pcs := [1]uintptr{callerPC}

	frame, _ := runtime.CallersFrames(pcs[:]).Next()
	if frame.File != "" {
		file := frame.File
		// keep the last 2 elements of the path.
		idx := strings.LastIndexByte(file, '/')
		if idx >= 0 {
			for i := 1; i < callerPathElements; i++ {
				idx = strings.LastIndexByte(file[:idx], '/')
				if idx < 0 {
					break
				}
			}

			file = file[idx+1:]
		}

		site = file + ":" + strconv.Itoa(frame.Line)
	}

	c.sites.Store(callerPC, site)

	return site
}

// appendPrefixedKey is appendKey of prefix+key, with no string made for the two.
func appendPrefixedKey(buf []byte, isJSON bool, prefix, key string) []byte {
	if isJSON {
		buf = append(buf, ',', '"')
		buf = appendEscaped(buf, prefix)
		buf = appendEscaped(buf, key)

		return append(buf, '"', ':')
	}

	buf = append(buf, ' ')
	buf = appendEscaped(buf, prefix)
	buf = appendEscaped(buf, key)

	return append(buf, '=')
}

func appendKey(buf []byte, isJSON bool, key string) []byte {
	if isJSON {
		buf = append(buf, ',', '"')
		buf = appendEscaped(buf, key)

		return append(buf, '"', ':')
	}

	buf = append(buf, ' ')
	buf = appendEscaped(buf, key)

	return append(buf, '=')
}

// appendAttr adds the attribute, a group with its keys under prefix. Where traceSeen is not nil, it is set when the
// attribute, or an attribute of a group without a key, has the key of the trace ID at the top level.
func (c *core) appendAttr(buf []byte, isJSON bool, prefix string, attr slog.Attr, traceSeen *bool) []byte {
	if traceSeen != nil && attr.Key == TraceIDKey {
		*traceSeen = true
	}

	attr.Value = attr.Value.Resolve()
	if attr.Equal(slog.Attr{}) {
		return buf
	}

	if attr.Value.Kind() == slog.KindGroup {
		group := attr.Value.Group()
		if len(group) == 0 {
			return buf
		}

		if attr.Key != "" {
			prefix += attr.Key + "."
		}

		if attr.Key != "" {
			// the attributes of a group with a key are under it: none of them is at the top level
			traceSeen = nil
		}

		for _, ga := range group {
			buf = c.appendAttr(buf, isJSON, prefix, ga, traceSeen)
		}

		return buf
	}

	buf = appendPrefixedKey(buf, isJSON, prefix, attr.Key)

	return c.appendValue(buf, isJSON, attr.Value)
}

func (c *core) appendValue(buf []byte, isJSON bool, val slog.Value) []byte {
	switch val.Kind() {
	case slog.KindString:
		return appendString(buf, isJSON, val.String())
	case slog.KindInt64:
		return strconv.AppendInt(buf, val.Int64(), base10)
	case slog.KindUint64:
		return strconv.AppendUint(buf, val.Uint64(), base10)
	case slog.KindFloat64:
		return appendFloat(buf, isJSON, val.Float64())
	case slog.KindBool:
		return strconv.AppendBool(buf, val.Bool())
	case slog.KindDuration:
		return strconv.AppendFloat(buf, float64(val.Duration())/nanosPerSecond, 'f', -1, floatBits)
	case slog.KindTime:
		return appendSeconds(buf, val.Time())
	case slog.KindAny, slog.KindGroup, slog.KindLogValuer:
		return c.appendAny(buf, isJSON, val.Any())
	}

	return appendString(buf, isJSON, val.String())
}

func appendFloat(buf []byte, isJSON bool, num float64) []byte {
	switch {
	case math.IsNaN(num):
		return appendString(buf, isJSON, "NaN")
	case math.IsInf(num, 1):
		return appendString(buf, isJSON, "+Inf")
	case math.IsInf(num, -1):
		return appendString(buf, isJSON, "-Inf")
	default:
		return strconv.AppendFloat(buf, num, 'f', -1, floatBits)
	}
}

// appendAny encodes the values that are not of a basic kind. An error is its message with the URLs in it reduced to
// scheme, host and path ([urlredact.RedactURLError]), a URL value is the same ([urlredact.WithoutSecrets]), so a call
// site that forgets cannot leak a secret of a URL; only attributes that hold an error or a URL value are looked at, no
// string is rewritten. A slice of strings is a list (comma separated in logfmt). Everything else goes through
// encoding/json (the encoded value is quoted in logfmt), which allocates: keep these values out of the hot paths.
func (c *core) appendAny(buf []byte, isJSON bool, val any) []byte {
	switch typed := val.(type) {
	case nil:
		return append(buf, "null"...)
	case error:
		return appendString(buf, isJSON, urlredact.ErrorText(typed))
	case *url.URL:
		if typed == nil {
			return append(buf, "null"...)
		}

		return appendString(buf, isJSON, urlredact.WithoutSecrets(typed).String())
	case url.URL:
		return appendString(buf, isJSON, urlredact.WithoutSecrets(&typed).String())
	case []byte:
		return appendString(buf, isJSON, string(typed))
	case []string:
		return appendStrings(buf, isJSON, typed)
	}

	encoded, err := json.Marshal(val, jsonkit.Wire(), json.WithMarshalers(c.urls))
	if err != nil {
		return appendString(buf, isJSON, "unsupported value type")
	}

	if isJSON {
		return append(buf, encoded...)
	}

	return appendString(buf, false, string(encoded))
}

func appendStrings(buf []byte, isJSON bool, list []string) []byte {
	if !isJSON {
		// logfmt has no list, the elements are joined with commas, like the former encoder did.
		joined := make([]byte, 0, initialBuffer)

		for i, s := range list {
			if i > 0 {
				joined = append(joined, ',')
			}

			joined = append(joined, s...)
		}

		return appendString(buf, false, string(joined))
	}

	buf = append(buf, '[')

	for i, s := range list {
		if i > 0 {
			buf = append(buf, ',')
		}

		buf = appendString(buf, true, s)
	}

	return append(buf, ']')
}

func appendString(buf []byte, isJSON bool, str string) []byte {
	if isJSON {
		buf = append(buf, '"')
		buf = appendEscaped(buf, str)

		return append(buf, '"')
	}

	quote := false

	for _, r := range str {
		if r <= ' ' || r == '=' || r == '"' || r == '\\' || r == utf8.RuneError {
			quote = true

			break
		}
	}

	if quote {
		buf = append(buf, '"')
	}

	buf = appendEscaped(buf, str)
	if quote {
		buf = append(buf, '"')
	}

	return buf
}

// appendEscaped adds str with the escapes of a JSON string, which are also the ones of a quoted logfmt value.
func appendEscaped(buf []byte, str string) []byte {
	for i := 0; i < len(str); {
		// a run of bytes that need no escape goes in with one append
		start := i
		for i < len(str) && needsNoEscape(str[i]) {
			i++
		}

		buf = append(buf, str[start:i]...)

		if i == len(str) {
			break
		}

		chr := str[i]
		if chr < utf8.RuneSelf {
			i++

			switch chr {
			case '"', '\\':
				buf = append(buf, '\\', chr)
			case '\n':
				buf = append(buf, '\\', 'n')
			case '\r':
				buf = append(buf, '\\', 'r')
			case '\t':
				buf = append(buf, '\\', 't')
			default:
				buf = append(buf, '\\', 'u', '0', '0', hexDigits[chr>>4], hexDigits[chr&0xf])
			}

			continue
		}

		r, size := utf8.DecodeRuneInString(str[i:])
		if r == utf8.RuneError && size == 1 {
			buf = append(buf, `�`...)
			i++

			continue
		}

		buf = append(buf, str[i:i+size]...)
		i += size
	}

	return buf
}

// needsNoEscape reports whether the byte is printable ASCII that is written as it is.
func needsNoEscape(chr byte) bool {
	return chr >= asciiControl && chr < utf8.RuneSelf && chr != '"' && chr != '\\'
}

// nestedURLs makes a URL value inside a struct, a slice or a map that is logged show scheme, host and path only, as a
// URL attribute does: the default encoding of a [url.URL] writes its query and its fragment.
func nestedURLs() *json.Marshalers {
	return json.JoinMarshalers(
		json.MarshalToFunc(func(enc *jsontext.Encoder, value *url.URL) error {
			if value == nil {
				return enc.WriteToken(jsontext.Null)
			}

			return enc.WriteToken(jsontext.String(urlredact.WithoutSecrets(value).String()))
		}),
		json.MarshalToFunc(func(enc *jsontext.Encoder, value url.URL) error {
			return enc.WriteToken(jsontext.String(urlredact.WithoutSecrets(&value).String()))
		}),
	)
}
