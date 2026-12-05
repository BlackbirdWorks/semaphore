package usage_test

import (
	"context"
	"fmt"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

// exampleReader writes a little usage with the relay's exporter and returns a reader on the same store. A real control
// plane has its own client and never runs the exporter.
func exampleReader() (*usage.Reader, func()) {
	ctx := context.Background()
	store, _ := valkeyfake.New(ctx, func() time.Time { return time.Date(2099, 6, 16, 12, 0, 0, 0, time.UTC) })
	dial := func() (valkey.Client, error) {
		return valkey.NewClient(valkey.ClientOption{
			InitAddress: []string{store.Addr()}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
		})
	}

	exp := &valkeyexporter.Exporter{
		Dial:            dial,
		HourlyRetention: valkeyexporter.DefaultHourlyRetention,
		DailyRetention:  valkeyexporter.DefaultDailyRetention,
		Now:             func() time.Time { return time.Date(2099, 6, 16, 12, 0, 0, 0, time.UTC) },
	}

	for _, rec := range standard() {
		_ = exp.Export(ctx, []exporter.ExportableEvent{rec})
	}

	client, _ := dial()
	reader, _ := usage.New(client)

	return reader, func() {
		client.Close()
		_ = exp.Close()
		store.Close()
	}
}

func ExampleReader_Total() {
	reader, done := exampleReader()
	defer done()

	from, to := time.Date(2099, 6, 15, 0, 0, 0, 0, time.UTC), time.Date(2099, 6, 16, 0, 0, 0, 0, time.UTC)

	total, res, _ := reader.Total(context.Background(), "tenant", "f", from, to)
	fmt.Println(total, res.Resolution, res.Period.From.Format(time.RFC3339), res.Period.To.Format(time.RFC3339))
	// Output: 18 day 2099-06-15T00:00:00Z 2099-06-16T00:00:00Z
}

func ExampleReader_Totals() {
	reader, done := exampleReader()
	defer done()

	from, to := time.Date(2099, 6, 15, 0, 0, 0, 0, time.UTC), time.Date(2099, 6, 16, 0, 0, 0, 0, time.UTC)

	res, _ := reader.Totals(context.Background(), "tenant", nil, from, to) // nil: every flag seen in the period
	fmt.Println(res.Counts)
	// Output: map[f:18 g:3]
}

func ExampleReader_Series() {
	reader, done := exampleReader()
	defer done()

	from, to := time.Date(2099, 6, 14, 0, 0, 0, 0, time.UTC), time.Date(2099, 6, 17, 0, 0, 0, 0, time.UTC)

	res, _ := reader.Series(context.Background(), "tenant", []string{"f"}, from, to, usage.Day)
	for _, point := range res.Series["f"] {
		fmt.Println(point.Start.Format("2006-01-02"), point.Count)
	}
	// Output:
	// 2099-06-14 5
	// 2099-06-15 18
	// 2099-06-16 13
}

func ExampleReader_LastUsed() {
	reader, done := exampleReader()
	defer done()

	last, _ := reader.LastUsed(context.Background(), "tenant", []string{"f", "never-seen"})
	fmt.Println(last["f"].Format(time.RFC3339), len(last))
	// Output: 2099-06-16T02:00:00Z 1
}

func ExampleReader_UnusedSince() {
	reader, done := exampleReader()
	defer done()

	since := time.Date(2099, 6, 16, 0, 0, 0, 0, time.UTC)

	page, _ := reader.UnusedSince(context.Background(), "tenant", since, 0, 100)
	for _, flag := range page.Flags {
		fmt.Println(flag.Flag, flag.LastUsed.Format(time.RFC3339))
	}
	// Output: g 2099-06-15T09:00:00Z
}

func ExampleReader_NeverUsed() {
	reader, done := exampleReader()
	defer done()

	never, _ := reader.NeverUsed(context.Background(), "tenant", []string{"f", "g", "brand-new"})
	fmt.Println(never)
	// Output: [brand-new]
}
