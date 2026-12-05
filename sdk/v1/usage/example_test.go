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

func exampleNow() time.Time { return time.Date(2099, 6, 16, 12, 0, 0, 0, time.UTC) }

// exampleClient writes a little usage with the relay's exporter and returns a Valkey client on the same store. A real
// control plane has its own client and never runs the exporter.
func exampleClient() (valkey.Client, func()) {
	ctx := context.Background()
	store, _ := valkeyfake.New(ctx, exampleNow)
	dial := func() (valkey.Client, error) {
		return valkey.NewClient(valkey.ClientOption{
			InitAddress: []string{store.Addr()}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
		})
	}

	exp := &valkeyexporter.Exporter{
		Dial:            dial,
		HourlyRetention: valkeyexporter.DefaultHourlyRetention,
		DailyRetention:  valkeyexporter.DefaultDailyRetention,
		Now:             exampleNow,
	}

	for _, rec := range roundTripRecords() {
		_ = exp.Export(ctx, []exporter.ExportableEvent{rec})
	}

	client, _ := dial()

	return client, func() {
		client.Close()
		_ = exp.Close()
		store.Close()
	}
}

func ExampleNewValkey() {
	client, done := exampleClient()
	defer done()

	ctx := context.Background()
	uc := usage.NewValkey(client, usage.WithClock(exampleNow))
	since := time.Date(2099, 6, 15, 0, 0, 0, 0, time.UTC)

	totals, _ := uc.FlagsFrom(ctx, since, usage.Flag{FlagSet: "default", Key: "checkout"}, usage.FlagSet{Name: "other"})
	for _, total := range totals {
		fmt.Println(total.Flag.FlagSet, total.Flag.Key, total.Count)
	}

	hourly, _ := uc.FlagsHourly(ctx, usage.Flag{FlagSet: "default", Key: "checkout"})
	fmt.Println(len(hourly[0].Buckets), "hourly buckets")
	// Output:
	// default checkout 25
	// other beta 100
	// 169 hourly buckets
}

func ExampleClient_UnusedSince() {
	client, done := exampleClient()
	defer done()

	uc := usage.NewValkey(client, usage.WithClock(exampleNow))

	page, _ := uc.UnusedSince(context.Background(), usage.FlagSet{Name: "default"},
		time.Date(2099, 6, 16, 0, 0, 0, 0, time.UTC), usage.Page{Limit: 10})
	for _, entry := range page.Flags {
		fmt.Println(entry.Flag.Key, entry.At.Format(time.RFC3339))
	}

	never, _ := uc.NeverUsed(context.Background(), usage.Flag{FlagSet: "default", Key: "checkout"},
		usage.Flag{FlagSet: "default", Key: "brand-new"})
	fmt.Println(never)
	// Output:
	// legacy 2099-06-15T09:00:00Z
	// [{default brand-new}]
}
