package semaphore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/requestlog"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// The paging of the list of unused flags.
const (
	defaultUnusedLimit = 100
	maxUnusedLimit     = 1000
)

// UsageRead is the controller of the usage endpoints of the admin API. It answers from the usage package, the same
// code that a control plane calls with its own client, so that an answer is the one the package gives.
type UsageRead struct {
	readers service.UsageReaders
	flags   service.FlagKeyLister
	now     func() time.Time
	// down holds the stores whose last read failed: a failure is logged when a store enters the set, and an answer
	// when it leaves it, not once for each request.
	down map[string]struct{}
	mu   sync.Mutex
}

// NewUsageRead returns the controller. now is the clock of the default end of a period.
func NewUsageRead(readers service.UsageReaders, flags service.FlagKeyLister, now func() time.Time) *UsageRead {
	return &UsageRead{readers: readers, flags: flags, now: now, down: map[string]struct{}{}}
}

// Totals reads the totals of the named flags, or of every flag seen when none is named.
func (h *UsageRead) Totals(ctx context.Context, in *UsageTotalsInput) (*UsageTotalsOutput, error) {
	body, err := h.readTotals(ctx, &in.UsageWindow, in.FlagSet, in.Keys)
	if err != nil {
		return nil, err
	}

	return &UsageTotalsOutput{Body: body}, nil
}

// Flag reads the usage of one flag: the same answer as the totals of that flag.
func (h *UsageRead) Flag(ctx context.Context, in *UsageFlagInput) (*UsageTotalsOutput, error) {
	body, err := h.readTotals(ctx, &in.UsageWindow, in.FlagSet, []string{in.Flag})
	if err != nil {
		return nil, err
	}

	return &UsageTotalsOutput{Body: body}, nil
}

// Last reads the last use of the flags. A flag that the store has not seen is absent.
func (h *UsageRead) Last(ctx context.Context, req *UsageLastInput) (*UsageLastOutput, error) {
	reader, name, err := h.readerOf(ctx, req.Exporter)
	if err != nil {
		return nil, err
	}

	seen, err := reader.LastUsed(ctx, selectorsOf(req.FlagSet, req.Keys)...)
	if err != nil {
		return nil, h.usageFailure(ctx, name, err)
	}

	h.answered(ctx, name)

	last := map[string]time.Time{}

	for _, entry := range seen {
		if entry.Seen {
			last[entry.Flag.Key] = entry.At
		}
	}

	return &UsageLastOutput{Body: UsageLast{LastUsed: last, FlagSet: req.FlagSet, Exporter: name}}, nil
}

// Unused lists the flags last used before the instant, oldest first, one page by cursor. The first page (no cursor)
// also carries the known flags that the store has never seen.
func (h *UsageRead) Unused(ctx context.Context, req *UsageUnusedInput) (*UsageUnusedOutput, error) {
	since, err := parseInstant(req.Since)
	if err != nil {
		return nil, badRequest("since: " + err.Error())
	}

	if req.Limit < 0 || req.Limit > maxUnusedLimit {
		return nil, badRequest("limit must not be negative and at most 1000")
	}

	known, ok := h.flags.FlagKeys(req.FlagSet)
	if !ok {
		return nil, httpFailure(http.StatusNotFound, "no flag set has that name")
	}

	reader, name, err := h.readerOf(ctx, req.Exporter)
	if err != nil {
		return nil, err
	}

	limit := req.Limit
	if limit == 0 {
		limit = defaultUnusedLimit
	}

	page, err := reader.UnusedSince(ctx, usage.FlagSet{Name: req.FlagSet}, since,
		usage.Page{Cursor: req.Cursor, Limit: limit})
	if err != nil {
		return nil, h.usageFailure(ctx, name, err)
	}

	h.answered(ctx, name)

	out := UsageUnused{
		Horizon: page.Horizon, Since: since, FlagSet: req.FlagSet, Exporter: name, Next: page.Next,
		Flags: make([]UsageUnusedFlag, len(page.Flags)),
	}

	for i, entry := range page.Flags {
		out.Flags[i] = UsageUnusedFlag{Flag: entry.Flag.Key, LastUsed: entry.At}
	}

	if req.Cursor == "" {
		out.NeverUsed, err = h.neverSeen(ctx, reader, name, req.FlagSet, known)
		if err != nil {
			return nil, err
		}
	}

	return &UsageUnusedOutput{Body: out}, nil
}

func (h *UsageRead) readTotals(
	ctx context.Context,
	win *UsageWindow,
	flagSet string,
	keys []string,
) (UsageTotals, error) {
	span, err := h.parse(win)
	if err != nil {
		return UsageTotals{}, err
	}

	reader, name, err := h.readerOf(ctx, win.Exporter)
	if err != nil {
		return UsageTotals{}, err
	}

	sel := selectorsOf(flagSet, keys)

	res, err := reader.FlagsBetween(ctx, span.from, span.until, sel...)
	if err != nil {
		return UsageTotals{}, h.usageFailure(ctx, name, err)
	}

	if !res.Period.From.Equal(res.Period.To) {
		// a window that clamping emptied never reached the store: it says nothing of the store's health
		h.answered(ctx, name)
	}

	counts := map[string]int64{}
	for _, total := range res.Totals {
		counts[total.Flag.Key] = total.Count
	}

	out := UsageTotals{
		Counts: counts, FlagSet: flagSet, Exporter: name, Resolution: resolutionOf(&res),
		Period: periodOf(res.Period), Partial: res.Partial,
	}

	if span.gran == 0 {
		return out, nil
	}

	series, err := reader.SeriesBetween(ctx, span.from, span.until, span.gran, sel...)
	if err != nil {
		return UsageTotals{}, h.usageFailure(ctx, name, err)
	}

	out.Series = &UsageSeries{
		Flags: map[string][]UsagePoint{}, Granularity: series.Granularity.String(),
		Period: periodOf(series.Period), Partial: series.Partial,
	}

	for _, one := range series.Series {
		out.Series.Flags[one.Flag.Key] = pointsOf(one.Buckets)
	}

	return out, nil
}

// neverSeen is the keys of the known flags that the store has no last use for.
func (h *UsageRead) neverSeen(
	ctx context.Context, reader *usage.Client, name, flagSet string, known []string,
) ([]string, error) {
	knownFlags := make([]usage.Flag, len(known))
	for i, key := range known {
		knownFlags[i] = usage.Flag{FlagSet: flagSet, Key: key}
	}

	neverFlags, err := reader.NeverUsed(ctx, knownFlags...)
	if err != nil {
		return nil, h.usageFailure(ctx, name, err)
	}

	h.answered(ctx, name)

	never := make([]string, len(neverFlags))
	for i, flag := range neverFlags {
		never[i] = flag.Key
	}

	return never, nil
}

// readerOf finds the reader of the entry: 404 when the relay has no such store, 503 when its client cannot be made.
func (h *UsageRead) readerOf(ctx context.Context, name string) (*usage.Client, string, error) {
	reader, resolved, err := h.readers.UsageReader(ctx, name)

	switch {
	case errors.Is(err, service.ErrNoUsageStore):
		return nil, "", httpFailure(http.StatusNotFound, "no exporter writes usage to a store")
	case errors.Is(err, service.ErrUnknownUsageStore):
		return nil, "", httpFailure(http.StatusNotFound, "no exporter of that name writes usage to a store")
	case err != nil:
		return nil, "", h.usageFailure(ctx, resolved, err)
	}

	return reader, resolved, nil
}

// answered notes that the store of the entry answered a read: the first answer after a failure is logged.
func (h *UsageRead) answered(ctx context.Context, name string) {
	h.mu.Lock()
	_, wasDown := h.down[name]
	delete(h.down, name)
	h.mu.Unlock()

	if wasDown {
		requestlog.From(ctx).LogAttrs(ctx, slog.LevelInfo, "the usage store answers again")
	}
}

// usageFailure is the error of a failed read: a bad question is a 400, a client that went away is a 499, a store that
// does not answer is a 503. The body and the log never carry the error of the store: it can name an address. A store
// is logged when it starts to fail, and again when it answers, never once for each request.
func (h *UsageRead) usageFailure(ctx context.Context, name string, err error) error {
	kind := h.readers.UsageKind(name)

	switch {
	case errors.Is(err, usage.ErrInvalidPage):
		return badRequest("invalid cursor") // a fixed text: the cursor and the adapter's wrapping are not echoed
	case errors.Is(err, usage.ErrInvalidPeriod), errors.Is(err, usage.ErrInvalidGranularity),
		errors.Is(err, usage.ErrResolutionUnavailable), errors.Is(err, usage.ErrEmptyKey),
		errors.Is(err, usage.ErrEmptyFlagSet), errors.Is(err, usage.ErrPeriodTooLarge):
		return badRequest(err.Error())
	}

	if errors.Is(ctx.Err(), context.Canceled) {
		return httpFailure(requestlog.StatusClientClosed, "the request was cancelled")
	}

	h.mu.Lock()
	_, wasDown := h.down[name]
	h.down[name] = struct{}{}
	h.mu.Unlock()

	if wasDown {
		return httpFailure(http.StatusServiceUnavailable, "the usage store is not available")
	}

	attrs := []slog.Attr{
		slog.Bool("timeout", errors.Is(err, context.DeadlineExceeded)),
		slog.Bool("canceled", errors.Is(err, context.Canceled)),
	}

	// the code of an answer of the server (a SQLSTATE, a reply word) tells a missing table or grant from an outage
	if code, ok := usage.ReplyCode(err); ok {
		attrs = append(attrs, slog.String(service.UsageReplyKey(kind), code))
	}

	requestlog.From(ctx).LogAttrs(ctx, slog.LevelWarn, "the usage store did not answer", attrs...)

	return httpFailure(http.StatusServiceUnavailable, "the usage store is not available")
}

// usageSpan is a parsed window: the granularity is zero when absent.
type usageSpan struct {
	from  time.Time
	until time.Time
	gran  usage.Granularity
}

// parse reads the period and the granularity of a window.
func (h *UsageRead) parse(win *UsageWindow) (usageSpan, error) {
	var span usageSpan

	if win.From == "" {
		return span, badRequest("from is required")
	}

	var err error

	span.from, err = parseInstant(win.From)
	if err != nil {
		return span, badRequest("from: " + err.Error())
	}

	span.until = h.now().UTC()

	if win.To != "" {
		span.until, err = parseInstant(win.To)
		if err != nil {
			return span, badRequest("to: " + err.Error())
		}
	}

	if win.Granularity != "" {
		span.gran, err = store.ParseGranularity(win.Granularity)
		if err != nil {
			return span, badRequest("granularity must be hour or day")
		}
	}

	return span, nil
}

// instantLayouts are the forms of an instant without a zone, read as UTC.
func instantLayouts() []string {
	return []string{"2006-01-02T15:04:05.999999999", "2006-01-02T15:04", "2006-01-02"}
}

var errInstant = errors.New("not an RFC 3339 time")

// parseInstant reads an RFC 3339 time; a time without a zone is UTC. The result is UTC.
func parseInstant(text string) (time.Time, error) {
	parsed, err := time.Parse(time.RFC3339Nano, text)
	if err == nil {
		return parsed.UTC(), nil
	}

	for _, layout := range instantLayouts() {
		parsed, err = time.Parse(layout, text)
		if err == nil {
			return parsed.UTC(), nil
		}
	}

	return time.Time{}, errInstant
}

// resolutionOf is the name that the API gives to the buckets that answered: "mixed" when hours and days did.
func resolutionOf(win *usage.Window) string {
	if win.Mixed {
		return "mixed"
	}

	return win.Granularity.String()
}

func periodOf(p usage.Period) UsagePeriod { return UsagePeriod{From: p.From.UTC(), To: p.To.UTC()} }

// selectorsOf names the flags of a request: the keys, or every flag of the set when none is named.
func selectorsOf(flagSet string, keys []string) []usage.Selector {
	if len(keys) == 0 {
		return []usage.Selector{usage.FlagSet{Name: flagSet}}
	}

	out := make([]usage.Selector, len(keys))
	for i, key := range keys {
		out[i] = usage.Flag{FlagSet: flagSet, Key: key}
	}

	return out
}

func pointsOf(points []usage.Bucket) []UsagePoint {
	out := make([]UsagePoint, len(points))
	for i, p := range points {
		out[i] = UsagePoint{Start: p.Start.UTC(), Count: p.Count}
	}

	return out
}

func badRequest(msg string) error { return httpFailure(http.StatusBadRequest, msg) }

// httpFailure is an error that the API answers with the status code.
func httpFailure(code int, msg string) error {
	return fmt.Errorf("usage: %w", helper.NewHTTPError(code, msg))
}
