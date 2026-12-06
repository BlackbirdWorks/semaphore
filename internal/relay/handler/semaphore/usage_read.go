package semaphore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/requestlog"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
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
}

// NewUsageRead returns the controller. now is the clock of the default end of a period.
func NewUsageRead(readers service.UsageReaders, flags service.FlagKeyLister, now func() time.Time) *UsageRead {
	return &UsageRead{readers: readers, flags: flags, now: now}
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
		return nil, usageFailure(ctx, err)
	}

	last := map[string]time.Time{}

	for _, entry := range seen {
		if entry.Seen {
			last[entry.Flag.Key] = entry.At
		}
	}

	return &UsageLastOutput{Body: UsageLast{LastUsed: last, FlagSet: req.FlagSet, Exporter: name}}, nil
}

// Unused lists the flags of the loaded flag set that the store never saw (marked), then the flags last used before the
// instant, oldest first.
func (h *UsageRead) Unused(ctx context.Context, req *UsageUnusedInput) (*UsageUnusedOutput, error) {
	since, err := parseInstant(req.Since)
	if err != nil {
		return nil, badRequest("since: " + err.Error())
	}

	if req.Offset < 0 || req.Limit < 0 || req.Limit > maxUnusedLimit {
		return nil, badRequest("offset and limit must be positive, limit at most 1000")
	}

	known, ok := h.flags.FlagKeys(req.FlagSet)
	if !ok {
		return nil, httpFailure(http.StatusNotFound, "no flag set has that name")
	}

	reader, name, err := h.readerOf(ctx, req.Exporter)
	if err != nil {
		return nil, err
	}

	never, err := neverSeen(ctx, reader, req.FlagSet, known)
	if err != nil {
		return nil, err
	}

	limit := req.Limit
	if limit == 0 {
		limit = defaultUnusedLimit
	}

	horizon, err := reader.Horizon(ctx)
	if err != nil {
		return nil, usageFailure(ctx, err)
	}

	out := UsageUnused{Horizon: horizon, Since: since, FlagSet: req.FlagSet, Exporter: name, Flags: []UsageUnusedFlag{}}

	// one list to page through: the flags that were never seen first, then the ones that went quiet, oldest first
	start := min(req.Offset, len(never))
	for _, flag := range never[start:min(start+limit, len(never))] {
		out.Flags = append(out.Flags, UsageUnusedFlag{Flag: flag, NeverUsed: true})
	}

	room := limit - len(out.Flags)
	if room == 0 && req.Offset+limit < len(never) {
		out.Next = req.Offset + limit

		return &UsageUnusedOutput{Body: out}, nil
	}

	// a full page of never-seen flags that ends the list of those still asks the store whether a stale flag follows
	page, err := reader.UnusedSince(ctx, usage.FlagSet{Name: req.FlagSet}, since,
		usage.Page{Offset: max(req.Offset-len(never), 0), Limit: max(room, 1)})
	if err != nil {
		return nil, usageFailure(ctx, err)
	}

	appendStale(&out, page, room, len(never))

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
		return UsageTotals{}, usageFailure(ctx, err)
	}

	counts := map[string]int64{}
	for _, total := range res.Totals {
		counts[total.Flag.Key] = total.Count
	}

	out := UsageTotals{
		Counts: counts, FlagSet: flagSet, Exporter: name, Resolution: string(res.Resolution),
		Period: periodOf(res.Period), Partial: res.Partial,
	}

	if span.gran == 0 {
		return out, nil
	}

	series, err := reader.SeriesBetween(ctx, span.from, span.until, span.gran, sel...)
	if err != nil {
		return UsageTotals{}, usageFailure(ctx, err)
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
func neverSeen(ctx context.Context, reader *usage.Client, flagSet string, known []string) ([]string, error) {
	knownFlags := make([]usage.Flag, len(known))
	for i, key := range known {
		knownFlags[i] = usage.Flag{FlagSet: flagSet, Key: key}
	}

	neverFlags, err := reader.NeverUsed(ctx, knownFlags...)
	if err != nil {
		return nil, usageFailure(ctx, err)
	}

	never := make([]string, len(neverFlags))
	for i, flag := range neverFlags {
		never[i] = flag.Key
	}

	return never, nil
}

// appendStale adds the flags that went quiet to the page, after the flags that were never seen. room is what is left
// of the page: when none is, only the next position tells that a stale flag follows.
func appendStale(out *UsageUnused, page usage.FlagPage, room, neverCount int) {
	if room == 0 {
		if len(page.Flags) > 0 {
			out.Next = neverCount
		}

		return
	}

	for _, entry := range page.Flags {
		used := entry.At
		out.Flags = append(out.Flags, UsageUnusedFlag{Flag: entry.Flag.Key, LastUsed: &used})
	}

	if page.More {
		out.Next = neverCount + page.Next
	}
}

// readerOf finds the reader of the entry: 404 when the relay has no such store, 503 when its client cannot be made.
func (h *UsageRead) readerOf(ctx context.Context, name string) (*usage.Client, string, error) {
	reader, resolved, err := h.readers.UsageReader(name)

	switch {
	case errors.Is(err, service.ErrNoUsageStore):
		return nil, "", httpFailure(http.StatusNotFound, "no exporter writes usage to a store")
	case errors.Is(err, service.ErrUnknownUsageStore):
		return nil, "", httpFailure(http.StatusNotFound, "no exporter of that name writes usage to a store")
	case err != nil:
		return nil, "", usageFailure(ctx, err)
	}

	return reader, resolved, nil
}

// usageFailure is the error of a failed read: a bad question is a 400, a store that does not answer is a 503. The
// body and the log never carry the error of the store: it can name an address.
func usageFailure(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, usage.ErrInvalidPeriod), errors.Is(err, usage.ErrInvalidGranularity),
		errors.Is(err, usage.ErrResolutionUnavailable), errors.Is(err, usage.ErrEmptyKey),
		errors.Is(err, usage.ErrEmptyFlagSet), errors.Is(err, usage.ErrInvalidPage),
		errors.Is(err, usage.ErrPeriodTooLarge):
		return badRequest(err.Error())
	}

	requestlog.From(ctx).LogAttrs(ctx, slog.LevelWarn, "the usage store did not answer",
		slog.Bool("timeout", errors.Is(err, context.DeadlineExceeded)),
		slog.Bool("canceled", errors.Is(err, context.Canceled)))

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
		span.gran, err = usage.ParseGranularity(win.Granularity)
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
