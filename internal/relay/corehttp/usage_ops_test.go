package corehttp_test

import (
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/internal/loadtest"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

// The paths of the usage routes of the ops port, for the flag set of the rig.
const (
	opsUsageFlags  = "/admin/v1/usage/" + setName + "/flags"
	opsUsageFlag   = opsUsageFlags + "/flag-0"
	opsUsageLast   = "/admin/v1/usage/" + setName + "/last-used"
	opsUsageUnused = "/admin/v1/usage/" + setName + "/unused"
	opsUsagePrefix = "ops"
)

// opsUsageWindow is the query of the window that holds the records of [opsUsageStore] in its first hour: from one
// hour before the static instant of the package to one hour after it.
func opsUsageWindow() string {
	return "?from=" + opsInstant(-time.Hour) + "&to=" + opsInstant(time.Hour)
}

// opsInstant is the static instant of the package moved by offset, as the ops API writes an instant.
func opsInstant(offset time.Duration) string { return usageEpoch().Add(offset).Format(time.RFC3339) }

// opsAnswer fills the instants of an expected answer: from, now, to are the window and its middle, lastA and lastB the
// last uses of flag-0 and flag-1.
func opsAnswer(template string) string {
	return strings.NewReplacer(
		"{from}", opsInstant(-time.Hour), "{horizon}", opsInstant(-usagefold.DefaultLastUsedRetention),
		"{mid}", opsInstant(0), "{to}", opsInstant(time.Hour),
		"{lastA}", opsInstant(-time.Second), "{lastB}", opsInstant(-30*time.Minute),
	).Replace(template)
}

func opsUsageStore(tb testing.TB) *valkeyfake.Store {
	tb.Helper()

	store := valkeyfake.Start(tb, usageEpoch)

	exp := &valkeyexporter.Exporter{
		Dial: func() (valkey.Client, error) {
			return valkey.NewClient(valkey.ClientOption{
				InitAddress: []string{store.Addr()}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
			})
		},
		KeyPrefix:         opsUsagePrefix,
		HourlyRetention:   usagefold.DefaultHourlyRetention,
		DailyRetention:    usagefold.DefaultDailyRetention,
		LastUsedRetention: usagefold.DefaultLastUsedRetention,
		Now:               usageEpoch,
	}

	tb.Cleanup(func() { assert.NoError(tb, exp.Close()) })

	record := func(flag string, count int64, used time.Time) exporter.ExportableEvent {
		return exporter.NewUsageEvent(&exporter.UsageEventParams{
			FlagSet:     setName,
			Key:         flag,
			Count:       count,
			LastUsed:    used,
			WindowStart: used.Add(-time.Minute),
			WindowEnd:   used,
		})
	}

	hour := usageEpoch().Add(-time.Hour)

	require.NoError(tb, exp.Export(tb.Context(), []exporter.ExportableEvent{
		record("flag-0", 5, hour),
		record("flag-1", 3, hour.Add(30*time.Minute)),
		record("flag-0", 2, hour.Add(time.Hour-time.Second)),
	}))

	return store
}

// opsUsageRig is a relay on the real chain with a valkey usage exporter that writes to the store; with no store the
// relay has no such exporter.
func opsUsageRig(tb testing.TB, address string) *v2 {
	tb.Helper()

	return opsUsageRigWith(tb, address, "")
}

// opsUsageRigWith is [opsUsageRig] with more settings on the usage exporter entry, written as ", name: value".
func opsUsageRigWith(tb testing.TB, address, settings string) *v2 {
	tb.Helper()

	opts := &v2Options{flags: loadtest.ManyFlagsYAML(3)}

	if address != "" {
		opts.connections = "  usagestore: {type: valkey, addresses: [\"" + address + "\"], forceSingleClient: true," +
			" timeouts: {connect: 10s}}\n"
		opts.usage = &usageOptions{
			now: usageEpoch,
			more: "  valkeyusage: {kind: valkey, connection: usagestore, eventType: usage, keyPrefix: " +
				opsUsagePrefix + settings + "}\n",
		}
	}

	return buildV2(tb, opts, nil)
}

// opsGet reads a path of the ops port with the admin key; "" sends no key.
func opsGet(tb testing.TB, base, path, key string) (int, string) {
	tb.Helper()

	headers := http.Header{}
	if key != "" {
		headers = keyHeader(key)
	}

	status, _, body := do(tb, http.MethodGet, base+path, "", headers)

	return status, string(body)
}

// TestUsageOps_Answers pins the JSON of every route through the real chain: the server, the admin key, the reader the
// core makes from the exporter entry, and a store written by the real exporter.
func TestUsageOps_Answers(t *testing.T) {
	t.Parallel()

	rig := opsUsageRig(t, opsUsageStore(t).Addr())

	tests := []struct {
		name       string
		path       string
		want       string
		wantStatus int
	}{
		{
			name: "totals of every flag with a series", path: opsUsageFlags + opsUsageWindow() + "&granularity=hour",
			wantStatus: http.StatusOK,
			want: `{"period":{"from":"{from}","to":"{to}"},` +
				`"counts":{"flag-0":7,"flag-1":3},` +
				`"series":{"period":{"from":"{from}","to":"{to}"},` +
				`"flags":{"flag-0":[{"start":"{from}","count":7},{"start":"{mid}","count":0}],` +
				`"flag-1":[{"start":"{from}","count":3},{"start":"{mid}","count":0}]},` +
				`"granularity":"hour","partial":false},` +
				`"flagSet":"tenant","exporter":"valkeyusage","resolution":"hour","partial":false}`,
		},
		{
			name: "totals of named flags", path: opsUsageFlags + opsUsageWindow() + "&keys=flag-1&keys=flag-2",
			wantStatus: http.StatusOK,
			want: `{"period":{"from":"{from}","to":"{to}"},` +
				`"counts":{"flag-1":3,"flag-2":0},"flagSet":"tenant","exporter":"valkeyusage",` +
				`"resolution":"hour","partial":false}`,
		},
		{
			name:       "totals of two flags in the repeated form",
			path:       opsUsageFlags + opsUsageWindow() + "&keys=flag-0&keys=flag-1",
			wantStatus: http.StatusOK,
			want: `{"period":{"from":"{from}","to":"{to}"},` +
				`"counts":{"flag-0":7,"flag-1":3},"flagSet":"tenant","exporter":"valkeyusage",` +
				`"resolution":"hour","partial":false}`,
		},
		{
			name: "a comma is part of a key", path: opsUsageFlags + opsUsageWindow() + "&keys=flag-0,flag-1",
			wantStatus: http.StatusOK,
			want: `{"period":{"from":"{from}","to":"{to}"},` +
				`"counts":{"flag-0,flag-1":0},"flagSet":"tenant","exporter":"valkeyusage",` +
				`"resolution":"hour","partial":false}`,
		},
		{
			name:       "last use of two flags in the repeated form",
			path:       opsUsageLast + "?keys=flag-0&keys=flag-1",
			wantStatus: http.StatusOK,
			want:       `{"lastUsed":{"flag-0":"{lastA}","flag-1":"{lastB}"},"flagSet":"tenant","exporter":"valkeyusage"}`,
		},
		{
			name: "one flag", path: opsUsageFlag + opsUsageWindow(), wantStatus: http.StatusOK,
			want: `{"period":{"from":"{from}","to":"{to}"},` +
				`"counts":{"flag-0":7},"flagSet":"tenant","exporter":"valkeyusage","resolution":"hour","partial":false}`,
		},
		{
			name: "last use", path: opsUsageLast + "?keys=flag-0&keys=flag-2", wantStatus: http.StatusOK,
			want: `{"lastUsed":{"flag-0":"{lastA}"},"flagSet":"tenant","exporter":"valkeyusage"}`,
		},
		{
			name: "unused", path: opsUsageUnused + "?since=" + opsInstant(0), wantStatus: http.StatusOK,
			want: `{"since":"{mid}","horizon":"{horizon}","flagSet":"tenant","exporter":"valkeyusage",` +
				`"neverUsed":["flag-2"],"flags":[` +
				`{"lastUsed":"{lastB}","flag":"flag-1"},` +
				`{"lastUsed":"{lastA}","flag":"flag-0"}]}`,
		},
		{name: "no from", path: opsUsageFlags, wantStatus: http.StatusBadRequest},
		{
			name:       "bad granularity",
			path:       opsUsageFlags + opsUsageWindow() + "&granularity=week",
			wantStatus: http.StatusBadRequest,
		},
		{name: "bad instant", path: opsUsageUnused + "?since=yesterday", wantStatus: http.StatusBadRequest},
		{
			name:       "from after to",
			path:       opsUsageFlags + "?from=" + opsInstant(time.Hour) + "&to=" + opsInstant(-time.Hour),
			wantStatus: http.StatusBadRequest,
		},
		{name: "unknown exporter", path: opsUsageLast + "?exporter=nope", wantStatus: http.StatusNotFound},
		{
			name: "unknown flag set", path: "/admin/v1/usage/nope/unused?since=" + opsInstant(0),
			wantStatus: http.StatusNotFound,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			status, body := opsGet(t, rig.opsURL, tt.path, adminKey)
			assert.Equal(t, tt.wantStatus, status, body)

			if tt.want != "" {
				assert.JSONEq(t, opsAnswer(tt.want), body)
			}
		})
	}
}

// TestUsageOps_Refusals: the usage routes refuse a missing or a wrong key exactly like the other admin routes, a
// flag-set key is no admin key, and the main port does not serve them at all.
func TestUsageOps_Refusals(t *testing.T) {
	t.Parallel()

	rig := opsUsageRig(t, opsUsageStore(t).Addr())

	paths := []string{
		opsUsageFlags + opsUsageWindow(),
		opsUsageFlag + opsUsageWindow(),
		opsUsageLast,
		opsUsageUnused + "?since=" + usageEpoch().Format(time.DateOnly),
	}

	for _, key := range []string{"", "no-such-key", tenantKey} {
		refStatus, refHeader, refBody := do(t, http.MethodPost, rig.opsURL+pathRefresh, "", keyHeader(key))
		require.Equal(t, http.StatusUnauthorized, refStatus)

		for _, path := range paths {
			headers := http.Header{}
			if key != "" {
				headers = keyHeader(key)
			}

			status, header, body := do(t, http.MethodGet, rig.opsURL+path, "", headers)
			assert.Equal(t, refStatus, status, "%q %s", key, path)
			assert.Equal(t, refHeader.Get("WWW-Authenticate"), header.Get("WWW-Authenticate"), "%q %s", key, path)
			assert.JSONEq(t, string(refBody), string(body), "%q %s", key, path)
		}
	}

	for _, path := range paths {
		for _, key := range []string{adminKey, tenantKey, ""} {
			status, _ := opsGet(t, rig.url, path, key)
			assert.Equal(t, http.StatusNotFound, status, "main port %s", path)
		}
	}
}

// TestUsageOps_NoStoreAndDown: a relay with no exporter that writes usage to a store answers 404 and a store that does
// not answer is a 503 whose body names no address.
func TestUsageOps_NoStoreAndDown(t *testing.T) {
	t.Parallel()

	gone := testhelpers.RefusedAddr(t) // refuses for the whole test

	tests := []struct {
		name       string
		rig        *v2
		path       string
		wantStatus int
	}{
		{name: "no exporter", rig: opsUsageRig(t, ""), path: opsUsageLast, wantStatus: http.StatusNotFound},
		{name: "store down", rig: opsUsageRig(t, gone), path: opsUsageLast, wantStatus: http.StatusServiceUnavailable},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			status, body := opsGet(t, tt.rig.opsURL, tt.path, adminKey)
			assert.Equal(t, tt.wantStatus, status, body)
			assert.NotContains(t, body, "127.0.0.1")
		})
	}
}

// TestUsageOps_ReloadDuringReads: a reload that replaces the exporter closes its reader while reads are in
// flight. Every read answers 200 or 503, and after the reload the new entry answers.
func TestUsageOps_ReloadDuringReads(t *testing.T) {
	t.Parallel()

	rig := opsUsageRig(t, opsUsageStore(t).Addr())

	const readers = 4

	stop := make(chan struct{})
	statuses := make(chan int, 1<<12)

	var group sync.WaitGroup

	client := testclient.New(t)

	for range readers {
		group.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}

				status, err := readStatus(t.Context(), client, rig.opsURL+opsUsageFlags+opsUsageWindow())
				if !assert.NoError(t, err) {
					return
				}

				select {
				case statuses <- status:
				default:
				}
			}
		})
	}

	// the same bootstrap file with another prefix: the exporter entry changes, so the reload replaces it (the core
	// applies only the admin keys live, so the runtime of the exporters is reloaded as the tests of events do)
	cfg, err := bootstrap.Parse(
		[]byte(strings.Replace(rig.base, "keyPrefix: "+opsUsagePrefix, "keyPrefix: other", 1)), nil,
		bootstrap.LoadOptions{
			LookupEnv:          nil,
			ReadFile:           nil,
			AllowInlineSecrets: false,
			SkipRelayChecks:    false,
		})
	require.NoError(t, err)

	report, err := rig.core.UsageReaders().Reload(t.Context(), events.SpecsFrom(cfg))
	require.NoError(t, err)
	assert.NotEmpty(t, report.Exporters.Replaced)

	// the new entry reads the new prefix: it holds no counts
	require.Eventually(t, func() bool {
		status, body := opsGet(t, rig.opsURL, opsUsageFlags+opsUsageWindow(), adminKey)

		return status == http.StatusOK && strings.Contains(body, `"counts":{}`)
	}, waitBound, time.Millisecond)

	close(stop)
	group.Wait()
	close(statuses)

	for status := range statuses {
		assert.Contains(t, []int{http.StatusOK, http.StatusServiceUnavailable}, status)
	}
}

// readStatus is the status of an admin read; it is safe to call off the test goroutine.
func readStatus(ctx context.Context, client *http.Client, url string) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		return 0, fmt.Errorf("building the read: %w", err)
	}

	req.Header.Set(xAPIKey, adminKey)

	resp, err := client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("reading: %w", err)
	}

	defer func() { _ = resp.Body.Close() }()

	return resp.StatusCode, nil
}

// opsBounded is the part of an answer that the bounded period test reads.
type opsBounded struct {
	Series *struct {
		Flags map[string][]any `json:"flags"`
	} `json:"series"`
	Period struct {
		From time.Time `json:"from"`
	} `json:"period"`
	Partial bool `json:"partial"`
}

// TestUsageOps_BoundedPeriod: a period that starts in the year 1 is clamped to what the store keeps and answers 200
// with few buckets, and a series of a whole flag set over the bucket bound is a 400 that names the bound.
func TestUsageOps_BoundedPeriod(t *testing.T) {
	t.Parallel()

	// the reader reads the clock of the static instant: its "now" is one hour before the end of the window
	wholeYears := "?from=0001-01-02&to=" + opsInstant(time.Hour) + "&granularity=hour"

	// a store that keeps hours for 1000 hours: more than the 744 buckets a flag set series may ask for
	long := opsUsageRigWith(t, opsUsageStore(t).Addr(), ", hourlyRetention: 1000h")
	short := opsUsageRig(t, opsUsageStore(t).Addr())

	status, body := opsGet(t, short.opsURL, opsUsageFlag+wholeYears, adminKey)
	require.Equal(t, http.StatusOK, status, body)

	var answer opsBounded

	require.NoError(t, jsonv2.Unmarshal([]byte(body), &answer, jsonkit.Lenient()), body)
	assert.True(t, answer.Partial, body)

	wantFrom := usageEpoch().Add(-usagefold.DefaultDailyRetention).Truncate(24 * time.Hour)
	assert.Equal(t, wantFrom, answer.Period.From, body)
	require.NotNil(t, answer.Series, body)
	assert.LessOrEqual(t, len(answer.Series.Flags["flag-0"]), int(usagefold.DefaultHourlyRetention/time.Hour)+2,
		body)

	status, body = opsGet(t, short.opsURL, opsUsageFlags+wholeYears, adminKey)
	assert.Equal(t, http.StatusOK, status, body)

	status, body = opsGet(t, long.opsURL, opsUsageFlags+wholeYears, adminKey)
	assert.Equal(t, http.StatusBadRequest, status, body)
	assert.Contains(t, body, "limited to 744 buckets")
}
