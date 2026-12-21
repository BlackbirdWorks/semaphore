package usage_test

import (
	"context"
	"fmt"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/usagetest"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

// exampleEnv is a Valkey client and the function that closes everything behind it.
type exampleEnv struct {
	client valkey.Client
	done   func()
}

// flagReader is the one method that quietFlags needs, defined where it is used; *usage.Client implements it.
type flagReader interface {
	UnusedSince(ctx context.Context, flagSet usage.FlagSet, since time.Time, page usage.Page) (usage.FlagPage, error)
}

// exampleClient writes a little usage with the relay's exporter and returns a Valkey client on the same store. A real
// control plane has its own client and never runs the exporter.
func exampleClient() exampleEnv {
	ctx := context.Background()
	//nolint:errcheck // example omits error handling for brevity
	store, _ := valkeyfake.New(ctx, now)
	dial := func() (valkey.Client, error) {
		return valkey.NewClient(valkey.ClientOption{
			InitAddress: []string{store.Addr()}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
		})
	}

	exp := &valkeyexporter.Exporter{
		Dial:            dial,
		HourlyRetention: usagefold.DefaultHourlyRetention,
		DailyRetention:  usagefold.DefaultDailyRetention,
		Now:             now,
	}

	for _, rec := range roundTripRecords() {
		//nolint:errcheck // example omits error handling for brevity
		_ = exp.Export(ctx, []exporter.ExportableEvent{rec})
	}

	//nolint:errcheck // example omits error handling for brevity
	client, _ := dial()

	return exampleEnv{client: client, done: func() {
		client.Close()
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = exp.Close()
		store.Close()
	}}
}

func ExampleClient_FlagsFrom() {
	env := exampleClient()
	defer env.done()

	client := env.client

	ctx := context.Background()
	//nolint:errcheck // example omits error handling for brevity
	backend, _ := valkeystore.New(client)
	reader := usage.New(backend, usage.WithClock(now))
	since := at(nowDay-1, 0, 0)

	checkout := usage.Flag{FlagSet: setDefault, Key: keyCheckout}

	//nolint:errcheck // example omits error handling for brevity
	totals, _ := reader.FlagsFrom(ctx, since, checkout, usage.FlagSet{Name: "other"})

	for _, total := range totals {
		_, _ = fmt.Println(total.Flag.FlagSet, total.Flag.Key, total.Count)
	}

	//nolint:errcheck // example omits error handling for brevity
	hourly, _ := reader.FlagsHourly(ctx, usage.Flag{FlagSet: setDefault, Key: keyCheckout})
	_, _ = fmt.Println(len(hourly[0].Buckets), "hourly buckets")
	// Output:
	// default checkout 25
	// other beta 100
	// 169 hourly buckets
}

func ExampleClient_UnusedSince() {
	env := exampleClient()
	defer env.done()

	client := env.client

	//nolint:errcheck // example omits error handling for brevity
	backend, _ := valkeystore.New(client)
	reader := usage.New(backend, usage.WithClock(now))

	//nolint:errcheck // example omits error handling for brevity
	page, _ := reader.UnusedSince(context.Background(), usage.FlagSet{Name: setDefault},
		at(nowDay, 0, 0), usage.Page{Limit: 10})
	for _, entry := range page.Flags {
		_, _ = fmt.Println(entry.Flag.Key, now().Sub(entry.At))
	}

	//nolint:errcheck // example omits error handling for brevity
	never, _ := reader.NeverUsed(context.Background(), usage.Flag{FlagSet: setDefault, Key: keyCheckout},
		usage.Flag{FlagSet: "default", Key: "brand-new"})
	_, _ = fmt.Println(never)
	// Output:
	// legacy 27h0m0s
	// [{default brand-new}]
}

// quietFlags is a function of a control plane: it depends on a small interface of its own, not on a Valkey client.
func quietFlags(ctx context.Context, reader flagReader, flagSet string, since time.Time) ([]string, error) {
	page, err := reader.UnusedSince(ctx, usage.FlagSet{Name: flagSet}, since, usage.Page{})
	if err != nil {
		return nil, fmt.Errorf("quiet flags: %w", err)
	}

	keys := make([]string, len(page.Flags))
	for i, entry := range page.Flags {
		keys[i] = entry.Flag.Key
	}

	return keys, nil
}

// A test of a control plane uses the in-memory store of package usagetest instead of a fake of the interface.
func ExampleNew() {
	store := usagetest.NewStore()
	store.Add(usage.Flag{FlagSet: setDefault, Key: "old"}, at(nowDay-5, 10, 0), 1)
	store.Add(usage.Flag{FlagSet: setDefault, Key: "busy"}, at(nowDay, 9, 0), 3)

	reader := usage.New(store, usage.WithClock(now))
	//nolint:errcheck // example omits error handling for brevity
	keys, _ := quietFlags(context.Background(), reader, setDefault, at(nowDay-1, 0, 0))

	_, _ = fmt.Println(keys)
	// Output: [old]
}

// Total is the count of one flag since an instant.
func ExampleClient_Total() {
	store := usagetest.NewStore()
	checkout := usage.Flag{FlagSet: setDefault, Key: keyCheckout}
	store.Add(checkout, at(nowDay, 9, 0), 3)

	reader := usage.New(store, usage.WithClock(now))
	//nolint:errcheck // example omits error handling for brevity
	total, _ := reader.Total(context.Background(), at(nowDay, 0, 0), checkout)

	_, _ = fmt.Println(total.Flag.Key, total.Count)
	// Output: checkout 3
}

// A [usage.FlagSet] selector reads every flag of a flag set that has usage.
func ExampleFlagSet() {
	store := usagetest.NewStore()
	store.Add(usage.Flag{FlagSet: setDefault, Key: "b"}, at(nowDay, 9, 0), 2)
	store.Add(usage.Flag{FlagSet: setDefault, Key: "a"}, at(nowDay, 9, 30), 1)

	reader := usage.New(store, usage.WithClock(now))
	//nolint:errcheck // example omits error handling for brevity
	totals, _ := reader.FlagsFrom(context.Background(), at(nowDay, 0, 0), usage.FlagSet{Name: setDefault})

	for _, total := range totals {
		_, _ = fmt.Println(total.Flag.Key, total.Count)
	}
	// Output:
	// a 1
	// b 2
}
