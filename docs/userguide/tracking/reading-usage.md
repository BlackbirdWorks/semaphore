# Reading usage

A usage exporter writes the number of evaluations of each flag to a store. Two ways read it back: the admin routes of
the relay, and a Go package. Both answer questions such as "how often was this flag used this week?" and "which flags
nobody uses any more?".

## Turn it on

The relay needs a connection and an exporter of a usage kind with `eventType: usage`, in the bootstrap file. The kinds:

| Kind | Store | Connection type | Page |
|---|---|---|---|
| `valkey` | Valkey or Redis | `valkey` | [Valkey exporter](../integrations/exporters/valkey.md) |

For example, with `valkey`:

```yaml
version: 2
connections:
  usagestore: {type: valkey, addresses: ["127.0.0.1:6379"], forceSingleClient: true}
exporters:
  counts: {kind: valkey, connection: usagestore, eventType: usage, flushInterval: 10s}
```

## Admin routes

The routes are on the ops port (a listener with `role: ops`, see [endpoints](../relay-proxy/endpoints.md)) and need an
admin key (`auth.adminKeys`) in `X-API-Key`. `{flagSet}` is the flag set name. Every route takes `exporter` (the exporter
entry to read, default the first by name). Without a usage exporter they answer `404`.

| Route | Query parameters | Answers |
|---|---|---|
| `GET /admin/v1/usage/{flagSet}/flags` | `from` (required), `to`, `granularity`, `keys` | counts of many flags |
| `GET /admin/v1/usage/{flagSet}/flags/{flagKey}` | `from` (required), `to`, `granularity` | counts of one flag |
| `GET /admin/v1/usage/{flagSet}/last-used` | `keys` | when each flag was last used |
| `GET /admin/v1/usage/{flagSet}/unused` | `since` (required), `cursor`, `limit` | flags not used since an instant |

`from`, `to` and `since` are RFC 3339 times in UTC; `to` defaults to now. `granularity` is `hour` or `day` and adds a
series of counts per hour or day. `keys` is repeated, once for each flag (`keys=a&keys=b`, never a comma list); without
it every flag with usage is returned. A period is widened to whole hours. `limit` is 100 by default and 1000 at most;
pass the `next` of the reply as `cursor` to get the next page. A bad or missing parameter gives `400`; a missing key
`401`; a store that does not answer `503`.

Counts since the start of the day, for every flag:

```shell
curl -s -H 'X-API-Key: admin-key-1' \
  'http://127.0.0.1:28732/admin/v1/usage/shop/flags?from=2026-12-06T00:00:00Z&to=2026-12-07T00:00:00Z'
```

```json
{"period":{"from":"2026-12-06T00:00:00Z","to":"2026-12-06T05:00:00Z"},"counts":{"banner-text":1,"new-checkout":3},"flagSet":"shop","exporter":"counts","resolution":"hour","partial":false}
```

The period ends at the end of the current hour, since the future has no counts. `partial: true` means part of the period is older
than the store keeps, so a count can be too low. With `granularity=hour` the reply also has a `series` of counts per hour,
zero-filled, for each flag.

The last use of two flags (`/flags/{flagKey}` answers like `/flags` for one flag):

```shell
curl -s -H 'X-API-Key: admin-key-1' 'http://127.0.0.1:28732/admin/v1/usage/shop/last-used?keys=new-checkout&keys=banner-text'
```

```json
{"lastUsed":{"banner-text":"2026-12-06T04:51:17Z","new-checkout":"2026-12-06T04:51:17Z"},"flagSet":"shop","exporter":"counts"}
```

Flags not used since an instant, oldest first. `neverUsed` (first page only) lists flags of the flag set that the
store has no use for at all; `horizon` is the oldest time the store can tell about:

```shell
curl -s -H 'X-API-Key: admin-key-1' 'http://127.0.0.1:28732/admin/v1/usage/shop/unused?since=2026-12-06T05:00:00Z&limit=10'
```

```json
{"since":"2026-12-06T05:00:00Z","horizon":"2025-12-06T04:51:27.31481674Z","flagSet":"shop","exporter":"counts","neverUsed":["old-promo"],"flags":[{"lastUsed":"2026-12-06T04:51:17Z","flag":"banner-text"},{"lastUsed":"2026-12-06T04:51:17Z","flag":"new-checkout"}]}
```

## From Go

The package `github.com/blackbirdworks/semaphore/sdk/v1/usage` reads the same store without the relay. The example
reads a `valkey` store and never closes the Valkey client you give it.

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
)

func main() {
	ctx := context.Background()

	client, err := valkey.NewClient(valkey.ClientOption{
		InitAddress:       []string{"127.0.0.1:6379"},
		ForceSingleClient: true,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	// Add usage.WithKeyPrefix("...") when the exporter entry sets keyPrefix.
	reader := usage.NewValkey(client)

	// Uses of one flag since the start of the day (UTC).
	since := time.Now().UTC().Truncate(24 * time.Hour)
	totals, err := reader.FlagsFrom(ctx, since, usage.Flag{FlagSet: "shop", Key: "new-checkout"})
	if err != nil {
		log.Fatal(err)
	}
	for _, total := range totals {
		fmt.Println(total.Flag.Key, total.Count)
	}

	// The first 100 flags of the set not used for a week; pass unused.Next as Cursor for the next page.
	cutoff := time.Now().UTC().Add(-7 * 24 * time.Hour)
	unused, err := reader.UnusedSince(ctx, usage.FlagSet{Name: "shop"}, cutoff, usage.Page{Limit: 100})
	if err != nil {
		log.Fatal(err)
	}
	for _, entry := range unused.Flags {
		fmt.Println("unused:", entry.Flag.Key, entry.At.Format(time.RFC3339))
	}
}
```

Other calls: `FlagsHourly` and `FlagsDaily` (a series per flag), `LastUsed`, and `NeverUsed` (which of the flags you
name have no use). Use `usage.FlagSet{Name: ...}` in place of `usage.Flag{...}` for every flag.

## Limits

- A call reads at most `usage.MaxBuckets` (10000) buckets per flag; a longer period is cut and `partial` says so.
- Counts are kept for `hourlyRetention` (7 days by default) and `dailyRetention` (30 days); a zero older than that can
  mean "expired". Last-use times have whole-second precision and are pruned after `lastUsedRetention`. These are
  settings of the usage [exporter](../integrations/exporters/README.md); the ops routes know them.
- The Go client above is not told them: it reads whatever the store holds, `Partial` is set only when a call is cut to
  `usage.MaxBuckets`, and `Horizon` is the zero time (unknown).
- Counts can be higher than the true number after a retry, because delivery is at least once.

Next: [exporters](../integrations/exporters/README.md).
