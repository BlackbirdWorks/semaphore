package semaphore

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/requestlog"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/usage/v1"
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

// UsageWindow is what the endpoints take to choose a store and a period.
type UsageWindow struct {
	// From is the start of the period (RFC 3339; with no zone it is UTC).
	From string `doc:"Start of the period, included. RFC 3339; a time without a zone is UTC." query:"from"`
	// To is the end of the period; now when absent.
	To string `doc:"End of the period, excluded. RFC 3339; a time without a zone is UTC. Default: now." query:"to"`
	// Granularity is hour or day: with it the answer carries a series.
	Granularity string `doc:"hour or day. With it, the answer carries a zero-filled series." query:"granularity"`
	// Exporter is the name of the exporter entry to read; the first by name when absent.
	Exporter string `doc:"Name of the valkey exporter entry to read. Default: the first by name." query:"exporter"`
}

// UsagePeriod is the effective period of an answer, UTC.
type UsagePeriod struct {
	From time.Time `json:"from"`
	To   time.Time `json:"to"`
}

// UsagePoint is the count of one bucket.
type UsagePoint struct {
	Start time.Time `json:"start"`
	Count int64     `json:"count"`
}

// UsageSeries is the series of an answer.
type UsageSeries struct {
	Flags       map[string][]UsagePoint `json:"flags"`
	Granularity string                  `json:"granularity"`
	Period      UsagePeriod             `json:"period"`
	Partial     bool                    `json:"partial"`
}

// UsageTotals is the answer of the totals of one or many flags.
type UsageTotals struct {
	Counts     map[string]int64 `json:"counts"`
	Series     *UsageSeries     `json:"series,omitempty"`
	FlagSet    string           `json:"flagSet"`
	Exporter   string           `json:"exporter"`
	Resolution string           `json:"resolution"`
	Period     UsagePeriod      `json:"period"`
	Partial    bool             `json:"partial"`
}

// UsageTotalsInput is the request of the totals of the flags of a flag set.
type UsageTotalsInput struct {
	UsageWindow
	FlagSet string   `doc:"Name of the flag set." path:"flagSet"`
	Keys    []string `doc:"Flags to read (repeat the parameter). Absent: every flag the store has seen in the period." explode:"true" query:"keys"`
}

// UsageTotalsOutput is the response of the totals.
type UsageTotalsOutput struct{ Body UsageTotals }

// UsageFlagInput is the request of the usage of one flag.
type UsageFlagInput struct {
	UsageWindow
	FlagSet string `doc:"Name of the flag set." path:"flagSet"`
	Flag    string `doc:"Key of the flag." path:"flagKey"`
}

// Totals reads the totals of the named flags, or of every flag seen when none is named.
func (h *UsageRead) Totals(ctx context.Context, in *UsageTotalsInput) (*UsageTotalsOutput, error) {
	body, err := h.totals(ctx, &in.UsageWindow, in.FlagSet, in.Keys)
	if err != nil {
		return nil, err
	}

	return &UsageTotalsOutput{Body: body}, nil
}

// Flag reads the usage of one flag: the same answer as the totals of that flag.
func (h *UsageRead) Flag(ctx context.Context, in *UsageFlagInput) (*UsageTotalsOutput, error) {
	body, err := h.totals(ctx, &in.UsageWindow, in.FlagSet, []string{in.Flag})
	if err != nil {
		return nil, err
	}

	return &UsageTotalsOutput{Body: body}, nil
}

func (h *UsageRead) totals(ctx context.Context, win *UsageWindow, flagSet string, keys []string) (UsageTotals, error) {
	from, until, gran, err := h.parse(win)
	if err != nil {
		return UsageTotals{}, err
	}

	reader, name, err := h.readerOf(ctx, win.Exporter)
	if err != nil {
		return UsageTotals{}, err
	}

	res, err := reader.Totals(ctx, flagSet, keys, from, until)
	if err != nil {
		return UsageTotals{}, usageFailure(ctx, err)
	}

	out := UsageTotals{
		Counts: res.Counts, FlagSet: flagSet, Exporter: name, Resolution: string(res.Resolution),
		Period: periodOf(res.Period), Partial: res.Partial,
	}

	if gran == 0 {
		return out, nil
	}

	series, err := reader.Series(ctx, flagSet, keys, from, until, gran)
	if err != nil {
		return UsageTotals{}, usageFailure(ctx, err)
	}

	out.Series = &UsageSeries{
		Flags: map[string][]UsagePoint{}, Granularity: series.Granularity.String(),
		Period: periodOf(series.Period), Partial: series.Partial,
	}

	for flag, points := range series.Series {
		out.Series.Flags[flag] = pointsOf(points)
	}

	return out, nil
}

// UsageLastInput is the request of the last use of flags.
type UsageLastInput struct {
	Exporter string   `doc:"Name of the valkey exporter entry to read. Default: the first by name." query:"exporter"`
	FlagSet  string   `doc:"Name of the flag set." path:"flagSet"`
	Keys     []string `doc:"Flags to read (repeat the parameter). Absent: every flag in the store." explode:"true" query:"keys"`
}

// UsageLast is the answer of the last use of flags.
type UsageLast struct {
	LastUsed map[string]time.Time `json:"lastUsed"`
	FlagSet  string               `json:"flagSet"`
	Exporter string               `json:"exporter"`
}

// UsageLastOutput is the response of the last use.
type UsageLastOutput struct{ Body UsageLast }

// Last reads the last use of the flags. A flag that the store has not seen is absent.
func (h *UsageRead) Last(ctx context.Context, in *UsageLastInput) (*UsageLastOutput, error) {
	reader, name, err := h.readerOf(ctx, in.Exporter)
	if err != nil {
		return nil, err
	}

	last, err := reader.LastUsed(ctx, in.FlagSet, in.Keys)
	if err != nil {
		return nil, usageFailure(ctx, err)
	}

	return &UsageLastOutput{Body: UsageLast{LastUsed: last, FlagSet: in.FlagSet, Exporter: name}}, nil
}

// UsageUnusedInput is the request of the flags not used since an instant.
type UsageUnusedInput struct {
	Since    string `doc:"Instant: flags not used since it. RFC 3339; a time without a zone is UTC." query:"since"`
	Exporter string `doc:"Name of the valkey exporter entry to read. Default: the first by name." query:"exporter"`
	FlagSet  string `doc:"Name of the flag set." path:"flagSet"`
	Offset   int    `doc:"Position in the list to start from; the next field of an answer gives it." query:"offset"`
	Limit    int    `doc:"Size of a page, 100 by default, 1000 at most." query:"limit"`
}

// UsageUnusedFlag is a flag that was not used since the instant.
type UsageUnusedFlag struct {
	LastUsed  *time.Time `json:"lastUsed,omitempty"`
	Flag      string     `json:"flag"`
	NeverUsed bool       `json:"neverUsed,omitempty"`
}

// UsageUnused is a page of the flags not used since an instant.
type UsageUnused struct {
	Since    time.Time         `json:"since"`
	FlagSet  string            `json:"flagSet"`
	Exporter string            `json:"exporter"`
	Flags    []UsageUnusedFlag `json:"flags"`
	Next     int               `json:"next,omitempty"`
}

// UsageUnusedOutput is the response of the unused flags.
type UsageUnusedOutput struct{ Body UsageUnused }

// Unused lists the flags of the loaded flag set that the store never saw (marked), then the flags last used before the
// instant, oldest first.
func (h *UsageRead) Unused(ctx context.Context, in *UsageUnusedInput) (*UsageUnusedOutput, error) {
	since, err := parseInstant(in.Since)
	if err != nil {
		return nil, badRequest("since: " + err.Error())
	}

	if in.Offset < 0 || in.Limit < 0 || in.Limit > maxUnusedLimit {
		return nil, badRequest("offset and limit must be positive, limit at most 1000")
	}

	known, ok := h.flags.FlagKeys(in.FlagSet)
	if !ok {
		return nil, helper.NewHTTPError(http.StatusNotFound, "no flag set has that name")
	}

	reader, name, err := h.readerOf(ctx, in.Exporter)
	if err != nil {
		return nil, err
	}

	never, err := reader.NeverUsed(ctx, in.FlagSet, known)
	if err != nil {
		return nil, usageFailure(ctx, err)
	}

	limit := in.Limit
	if limit == 0 {
		limit = defaultUnusedLimit
	}

	out := UsageUnused{Since: since, FlagSet: in.FlagSet, Exporter: name, Flags: []UsageUnusedFlag{}}

	// one list to page through: the flags that were never seen first, then the ones that went quiet, oldest first
	start := min(in.Offset, len(never))
	for _, flag := range never[start:min(start+limit, len(never))] {
		out.Flags = append(out.Flags, UsageUnusedFlag{Flag: flag, NeverUsed: true})
	}

	room := limit - len(out.Flags)
	if room == 0 && in.Offset+limit < len(never) {
		out.Next = in.Offset + limit

		return &UsageUnusedOutput{Body: out}, nil
	}

	// a full page of never-seen flags that ends the list of those still asks the store whether a stale flag follows
	probe := max(room, 1)

	page, err := reader.UnusedSince(ctx, in.FlagSet, since, max(in.Offset-len(never), 0), probe)
	if err != nil {
		return nil, usageFailure(ctx, err)
	}

	if room > 0 {
		for _, entry := range page.Flags {
			used := entry.LastUsed
			out.Flags = append(out.Flags, UsageUnusedFlag{Flag: entry.Flag, LastUsed: &used})
		}

		if page.Next > 0 {
			out.Next = len(never) + page.Next
		}
	} else if len(page.Flags) > 0 {
		out.Next = len(never)
	}

	return &UsageUnusedOutput{Body: out}, nil
}

// readerOf finds the reader of the entry: 404 when the relay has no such store, 503 when its client cannot be made.
func (h *UsageRead) readerOf(ctx context.Context, name string) (*usage.Reader, string, error) {
	reader, resolved, err := h.readers.UsageReader(name)

	switch {
	case errors.Is(err, service.ErrNoUsageStore):
		return nil, "", helper.NewHTTPError(http.StatusNotFound, "no exporter writes usage to a store")
	case errors.Is(err, service.ErrUnknownUsageStore):
		return nil, "", helper.NewHTTPError(http.StatusNotFound, "no exporter of that name writes usage to a store")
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
		errors.Is(err, usage.ErrResolutionUnavailable):
		return badRequest(err.Error())
	}

	requestlog.From(ctx).Warn("the usage store did not answer",
		"timeout", errors.Is(err, context.DeadlineExceeded), "canceled", errors.Is(err, context.Canceled))

	return helper.NewHTTPError(http.StatusServiceUnavailable, "the usage store is not available")
}

// parse reads the period and the granularity of a window; the granularity is zero when absent.
func (h *UsageRead) parse(win *UsageWindow) (from, until time.Time, gran usage.Granularity, err error) {
	if win.From == "" {
		return from, until, 0, badRequest("from is required")
	}

	from, err = parseInstant(win.From)
	if err != nil {
		return from, until, 0, badRequest("from: " + err.Error())
	}

	until = h.now().UTC()

	if win.To != "" {
		until, err = parseInstant(win.To)
		if err != nil {
			return from, until, 0, badRequest("to: " + err.Error())
		}
	}

	if win.Granularity != "" {
		gran, err = usage.ParseGranularity(win.Granularity)
		if err != nil {
			return from, until, 0, badRequest("granularity must be hour or day")
		}
	}

	return from, until, gran, nil
}

// instantLayouts are the forms of an instant without a zone, read as UTC.
var instantLayouts = []string{"2006-01-02T15:04:05.999999999", "2006-01-02T15:04", "2006-01-02"}

var errInstant = errors.New("not an RFC 3339 time")

// parseInstant reads an RFC 3339 time; a time without a zone is UTC. The result is UTC.
func parseInstant(text string) (time.Time, error) {
	at, err := time.Parse(time.RFC3339Nano, text)
	if err == nil {
		return at.UTC(), nil
	}

	for _, layout := range instantLayouts {
		at, err = time.ParseInLocation(layout, text, time.UTC)
		if err == nil {
			return at.UTC(), nil
		}
	}

	return time.Time{}, errInstant
}

func periodOf(p usage.Period) UsagePeriod { return UsagePeriod{From: p.From.UTC(), To: p.To.UTC()} }

func pointsOf(points []usage.Point) []UsagePoint {
	out := make([]UsagePoint, len(points))
	for i, p := range points {
		out[i] = UsagePoint{Start: p.Start.UTC(), Count: p.Count}
	}

	return out
}

func badRequest(msg string) error { return helper.NewHTTPError(http.StatusBadRequest, msg) }
