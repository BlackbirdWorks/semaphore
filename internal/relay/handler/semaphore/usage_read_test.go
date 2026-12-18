package semaphore_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

// usageSet is the flag set of the records.
const usageSet = "tenant"

// usageNow is the clock of the usage tests: a day after the static instant of the package (clocktest.Instant). The
// other instants and the dates of the requests are offsets of it.
func usageNow() time.Time { return clocktest.Instant().Add(24 * time.Hour) }

// usageAt is the instant at hour and minute on the day before usageNow, in UTC.
func usageAt(hour, minute int) time.Time {
	return usageNow().Truncate(24 * time.Hour).Add(
		-24*time.Hour + time.Duration(hour)*time.Hour + time.Duration(minute)*time.Minute)
}

// usageDay is the date of the day before usageNow as a request writes it, and usageToday the date of usageNow.
func usageDay() string   { return usageAt(0, 0).Format(time.DateOnly) }
func usageToday() string { return usageNow().Format(time.DateOnly) }

// usageReaders gives one reader, or the error of the lookup.
type usageReaders struct {
	err    error
	reader *usage.Client
	kind   string
}

func (u usageReaders) UsageKind(string) string { return u.kind }

func (u usageReaders) UsageReader(_ context.Context, name string) (*usage.Client, string, error) {
	if name == "" {
		name = "usage-store"
	}

	return u.reader, name, u.err
}

type usageFlags map[string][]string

func (u usageFlags) FlagKeys(flagSet string) ([]string, bool) {
	keys, ok := u[flagSet]

	return keys, ok
}

// usageStore writes the records with the real exporter into a fake store and returns a reader of it.
func usageStore(t *testing.T) (func() (valkey.Client, error), *usage.Client) {
	t.Helper()

	store := valkeyfake.Start(t, usageNow)
	dial := func() (valkey.Client, error) {
		return valkey.NewClient(valkey.ClientOption{
			InitAddress: []string{store.Addr()}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
		})
	}

	exp := &valkeyexporter.Exporter{
		Dial: dial, HourlyRetention: usagefold.DefaultHourlyRetention,
		DailyRetention: usagefold.DefaultDailyRetention, Now: usageNow,
	}

	t.Cleanup(func() { assert.NoError(t, exp.Close()) })

	rec := func(flag string, count int64, when time.Time) exporter.ExportableEvent {
		return exporter.NewUsageEvent(&exporter.UsageEventParams{
			FlagSet:     usageSet,
			Key:         flag,
			Count:       count,
			LastUsed:    when,
			WindowStart: when.Add(-time.Minute),
			WindowEnd:   when,
		})
	}

	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{
		rec("f", 5, usageAt(9, 0)), rec("g", 3, usageAt(9, 30)), rec("f", 2, usageAt(10, 0)),
	}))

	client, err := dial()
	require.NoError(t, err)
	t.Cleanup(client.Close)

	backend, err := valkeystore.New(client)
	require.NoError(t, err)

	return dial, usage.New(backend, usage.WithClock(usageNow))
}

// failure wraps the error of a call, nil stays nil.
func failure(err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("usage call: %w", err)
}

func httpErrorOf(t *testing.T, err error) (int, string) {
	t.Helper()

	var httpErr *helper.HTTPError

	require.ErrorAs(t, err, &httpErr)

	return httpErr.Code, httpErr.Message
}

func TestUsageRead_Answers(t *testing.T) {
	t.Parallel()

	dial, reader := usageStore(t)
	ctrl := semaphore.NewUsageRead(
		usageReaders{reader: reader}, usageFlags{usageSet: {"f", "g", usageNever}}, usageNow)

	window := semaphore.UsageWindow{
		From:        usageAt(9, 0).Format("2006-01-02T15:04:05"),
		To:          usageAt(11, 0).Format(time.RFC3339),
		Granularity: "hour",
	}

	t.Run("many flags with a series", func(t *testing.T) {
		t.Parallel()

		out, err := ctrl.Totals(t.Context(), &semaphore.UsageTotalsInput{UsageWindow: window, FlagSet: usageSet})
		require.NoError(t, err)

		assert.Equal(t, map[string]int64{"f": 7, "g": 3}, out.Body.Counts)
		assert.Equal(t, "hour", out.Body.Resolution)
		assert.Equal(t, "usage-store", out.Body.Exporter)
		assert.Equal(t, usageAt(9, 0), out.Body.Period.From)
		assert.Equal(t, usageAt(11, 0), out.Body.Period.To)
		require.NotNil(t, out.Body.Series)
		assert.Equal(t, "hour", out.Body.Series.Granularity)
		assert.Equal(
			t,
			[]semaphore.UsagePoint{{Start: usageAt(9, 0), Count: 5}, {Start: usageAt(10, 0), Count: 2}},
			out.Body.Series.Flags["f"],
		)
	})

	t.Run("one flag is the totals of that flag", func(t *testing.T) {
		t.Parallel()

		in := semaphore.UsageFlagInput{UsageWindow: window, FlagSet: usageSet, Flag: "f"}
		out, err := ctrl.Flag(t.Context(), &in)
		require.NoError(t, err)
		assert.Equal(t, map[string]int64{"f": 7}, out.Body.Counts)
	})

	t.Run("equals the package answer", func(t *testing.T) {
		t.Parallel()

		client, err := dial()
		require.NoError(t, err)
		t.Cleanup(client.Close)

		backend, err := valkeystore.New(client)
		require.NoError(t, err)

		own := usage.New(backend, usage.WithClock(usageNow))

		want, err := own.FlagsBetween(t.Context(), usageAt(9, 0), usageAt(11, 0),
			usage.Flag{FlagSet: usageSet, Key: "f"}, usage.Flag{FlagSet: usageSet, Key: "g"})
		require.NoError(t, err)

		wantCounts := map[string]int64{}
		for _, total := range want.Totals {
			wantCounts[total.Flag.Key] = total.Count
		}

		got, err := ctrl.Totals(t.Context(), &semaphore.UsageTotalsInput{
			UsageWindow: window, FlagSet: usageSet, Keys: []string{"g", "f"},
		})
		require.NoError(t, err)
		assert.Equal(t, wantCounts, got.Body.Counts)
		assert.Equal(t, want.Granularity.String(), got.Body.Resolution)
		assert.Equal(t, want.Partial, got.Body.Partial)
	})

	t.Run("last use", func(t *testing.T) {
		t.Parallel()

		out, err := ctrl.Last(
			t.Context(),
			&semaphore.UsageLastInput{FlagSet: usageSet, Keys: []string{"f", usageNever}},
		)
		require.NoError(t, err)
		assert.Equal(t, map[string]time.Time{"f": usageAt(10, 0)}, out.Body.LastUsed)
	})

	t.Run("unused pages by cursor, never seen on the first page", func(t *testing.T) {
		t.Parallel()

		req := &semaphore.UsageUnusedInput{FlagSet: usageSet, Since: usageToday(), Limit: 1}
		first, err := ctrl.Unused(t.Context(), req)
		require.NoError(t, err)
		assert.Equal(t, []string{usageNever}, first.Body.NeverUsed)
		require.Len(t, first.Body.Flags, 1)
		assert.Equal(t, "g", first.Body.Flags[0].Flag)
		assert.NotEmpty(t, first.Body.Next)

		req.Cursor = first.Body.Next
		second, err := ctrl.Unused(t.Context(), req)
		require.NoError(t, err)
		assert.Empty(t, second.Body.NeverUsed, "the never-seen flags are on the first page only")
		require.Len(t, second.Body.Flags, 1)
		assert.Equal(t, "f", second.Body.Flags[0].Flag)
		assert.Equal(t, usageAt(10, 0), second.Body.Flags[0].LastUsed)
		assert.Empty(t, second.Body.Next)

		req.Cursor = "%%%"
		_, err = ctrl.Unused(t.Context(), req)
		require.Error(t, err)

		code, message := httpErrorOf(t, err)
		assert.Equal(t, http.StatusBadRequest, code)
		assert.Equal(t, "invalid cursor", message, "a fixed text: no adapter path, no echo of the input")
	})
}

func TestUsageRead_Errors(t *testing.T) {
	t.Parallel()

	_, reader := usageStore(t)
	flags := usageFlags{usageSet: {"f"}}
	good := usageReaders{reader: reader}
	weekly := semaphore.UsageWindow{From: usageDay(), Granularity: "week"}
	fromJune15 := semaphore.UsageWindow{From: usageDay()}
	backwards := semaphore.UsageWindow{From: usageDay(), To: usageAt(0, 0).Add(-24 * time.Hour).Format(time.DateOnly)}
	store := fmt.Errorf("dial tcp 10.9.8.7:6379 secret-address: %w", io.ErrClosedPipe)

	tests := []struct {
		call    func(ctrl *semaphore.UsageRead) error
		readers usageReaders
		name    string
		want    int
	}{
		{name: "no from", readers: good, want: http.StatusBadRequest, call: func(c *semaphore.UsageRead) error {
			_, err := c.Totals(t.Context(), &semaphore.UsageTotalsInput{FlagSet: usageSet})

			return failure(err)
		}},
		{name: "bad granularity", readers: good, want: http.StatusBadRequest, call: func(c *semaphore.UsageRead) error {
			_, err := c.Totals(t.Context(), &semaphore.UsageTotalsInput{
				FlagSet: usageSet, UsageWindow: weekly,
			})

			return failure(err)
		}},
		{name: "bad instant", readers: good, want: http.StatusBadRequest, call: func(c *semaphore.UsageRead) error {
			_, err := c.Last(t.Context(), &semaphore.UsageLastInput{FlagSet: usageSet})
			require.NoError(t, err)

			_, err = c.Unused(t.Context(), &semaphore.UsageUnusedInput{FlagSet: usageSet, Since: "yesterday"})

			return failure(err)
		}},
		{name: "from after to", readers: good, want: http.StatusBadRequest, call: func(c *semaphore.UsageRead) error {
			_, err := c.Flag(t.Context(), &semaphore.UsageFlagInput{
				FlagSet: usageSet, Flag: "f", UsageWindow: backwards,
			})

			return failure(err)
		}},
		{name: "empty flag key", readers: good, want: http.StatusBadRequest, call: func(c *semaphore.UsageRead) error {
			_, err := c.Totals(t.Context(), &semaphore.UsageTotalsInput{
				FlagSet: usageSet, Keys: []string{""}, UsageWindow: fromJune15,
			})

			return failure(err)
		}},
		{name: "unknown flag set", readers: good, want: http.StatusNotFound, call: func(c *semaphore.UsageRead) error {
			_, err := c.Unused(t.Context(), &semaphore.UsageUnusedInput{FlagSet: "nope", Since: usageToday()})

			return failure(err)
		}},
		{
			name: "no usage store", readers: usageReaders{err: service.ErrNoUsageStore}, want: http.StatusNotFound,
			call: func(c *semaphore.UsageRead) error {
				_, err := c.Last(t.Context(), &semaphore.UsageLastInput{FlagSet: usageSet})

				return failure(err)
			},
		},
		{
			name: "unknown exporter", readers: usageReaders{err: service.ErrUnknownUsageStore},
			want: http.StatusNotFound, call: func(c *semaphore.UsageRead) error {
				_, err := c.Last(t.Context(), &semaphore.UsageLastInput{FlagSet: usageSet, Exporter: "x"})

				return failure(err)
			},
		},
		{
			name: "store down at dial", readers: usageReaders{err: errors.Join(usage.ErrStore, store)},
			want: http.StatusServiceUnavailable, call: func(c *semaphore.UsageRead) error {
				_, err := c.Last(t.Context(), &semaphore.UsageLastInput{FlagSet: usageSet})

				return failure(err)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tt.call(semaphore.NewUsageRead(tt.readers, flags, usageNow))
			require.Error(t, err)

			code, message := httpErrorOf(t, err)
			assert.Equal(t, tt.want, code)
			assert.NotContains(t, message, "10.9.8.7")
			assert.NotContains(t, message, "secret-address")
		})
	}
}

// usageNever is the known flag that the store never saw.
const usageNever = "never"
