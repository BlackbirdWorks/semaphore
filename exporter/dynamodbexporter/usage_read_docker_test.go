//go:build docker

package dynamodbexporter_test

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/dynamodbexporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/usagetest"
)

// liveFlag is the flag of the items that a read must still return.
const liveFlag = "live"

// An item that has expired but is not deleted yet (the time to live of the service is lazy) is invisible to every read.
// goneFlag is the flag of the item that expired but was not deleted.
const goneFlag = "gone"

// exporterSeeder writes through the real exporter: every Add is one flush.
type exporterSeeder struct {
	tb testing.TB
	// exporter makes a relay that has just started: the writes of earlier Adds are the writes of other relays.
	exporter func() *dynamodbexporter.Exporter
}

// readNow is the one instant of the read tests: the clock of the exporter and of the reader. The contract writes
// around the 15th of June 2099.
func readNow() time.Time { return time.Date(2099, 6, 16, 12, 0, 0, 0, time.UTC) }

func (s exporterSeeder) Add(flag usage.Flag, when time.Time, count int64) {
	s.tb.Helper()

	ctx, cancel := context.WithTimeout(s.tb.Context(), bound)
	defer cancel()

	// the relay that wrote this is a relay of its time: it counted the record within a day of its bucket
	relay := s.exporter()
	relay.Now = func() time.Time {
		if soon := when.Add(time.Minute); soon.Before(readNow()) {
			return soon
		}

		return readNow()
	}

	require.NoError(s.tb, relay.Export(ctx, []exporter.ExportableEvent{
		exporter.NewUsageEvent(&exporter.UsageEventParams{
			FlagSet:     flag.FlagSet,
			Key:         flag.Key,
			Count:       count,
			LastUsed:    when,
			WindowStart: when.Add(-time.Minute),
			WindowEnd:   when,
		}),
	}))
}

// readPair is the real exporter and the adapter on one fresh table of the emulator, with the clock of both.
func readPair(t *testing.T, lastUsedRetention time.Duration) (table, *dynamodbstore.Store, exporterSeeder) {
	t.Helper()

	tbl := newTable(t, true)
	exp := func() *dynamodbexporter.Exporter {
		return &dynamodbexporter.Exporter{
			Client: tbl.client, Table: tbl.name, Now: readNow, Timeout: bound,
			HourlyRetention: usagefold.DefaultHourlyRetention, DailyRetention: usagefold.DefaultDailyRetention,
			LastUsedRetention: lastUsedRetention,
		}
	}

	reader, err := dynamodbstore.New(
		tbl.client,
		dynamodbstore.WithTable(tbl.name),
		dynamodbstore.WithNow(readNow),
		dynamodbstore.WithReadTimeout(bound),
	)
	require.NoError(t, err)

	return tbl, reader, exporterSeeder{tb: t, exporter: exp}
}

// TestStore_ContractEmulator runs the contract that every store passes on the emulator, with items written by the real
// exporter: the reader and the writer agree on the key, the resolution, the seconds and the expiry.
func TestStore_ContractEmulator(t *testing.T) {
	t.Parallel()

	for name, retention := range map[string]time.Duration{
		"last use never expires": 0, "last use expires later": usagefold.DefaultLastUsedRetention,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			cfg := usagetest.Config{MaxKeyBytes: dynamoschema.MaxFlagBytes}

			usagetest.RunStoreContractWith(t, cfg, func(t *testing.T) (usage.Store, usagetest.Seeder) {
				t.Helper()

				_, reader, seed := readPair(t, retention)

				return reader, seed
			})
		})
	}
}

// put writes one item as it is, whatever the exporter would write.
func (tb table) put(t *testing.T, row map[string]types.AttributeValue) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()

	_, err := tb.client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(tb.name), Item: row})
	require.NoError(t, err)
}

func numAttr(value int64) *types.AttributeValueMemberN {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(value, 10)}
}

// lastRow is an item of a last use, with an expiry when exp is not zero.
func lastRow(set, flag string, at, exp int64) map[string]types.AttributeValue {
	gsk, _ := dynamoschema.LastGSK(at, flag)
	row := map[string]types.AttributeValue{
		"pk": strAttr(dynamoschema.LastPK(set)), "sk": strAttr(flag), "at": numAttr(at),
		"gpk": strAttr(dynamoschema.LastPK(set)), "gsk": strAttr(gsk),
	}

	if exp != 0 {
		row["exp"] = numAttr(exp)
	}

	return row
}

// A scan reads every entry once, in the order of (last use, key), at every page size, with entries that share a second
// and with expired and foreign entries between them: the filter takes a share of what a page evaluates, and the pages
// still do not repeat or skip an entry.
func TestStore_ScanPagesEmulator(t *testing.T) {
	t.Parallel()

	tbl, reader, seed := readPair(t, 0)
	base := time.Date(2099, 6, 15, 0, 0, 0, 0, time.UTC)

	want := make([]string, 0, 24)

	for second := range 8 {
		for _, flag := range []string{"a", "b", "c"} {
			key := fmt.Sprintf("%s%d", flag, second)
			seed.Add(usage.Flag{FlagSet: "web", Key: key}, base.Add(time.Duration(second)*time.Second), 1)

			want = append(want, key)

			// between the valid entries of each second: one that has expired (but is not deleted yet), and the foreign
			tbl.put(t, lastRow("web", "aa-expired"+key, base.Unix()+int64(second), readNow().Unix()-1))
			tbl.put(t, map[string]types.AttributeValue{
				"pk": strAttr(dynamoschema.LastPK("web")),
				"sk": strAttr("ab-foreign" + key),
				"gpk": strAttr(
					dynamoschema.LastPK("web"),
				),
				"gsk": strAttr(fmt.Sprintf("%020d#other", base.Unix()+int64(second))),
				"at":  strAttr("text"),
			})
		}
	}

	for _, size := range []int{1, 7, 1000} {
		var (
			got    []string
			cursor string
		)

		for range 100 {
			ctx, cancel := context.WithTimeout(t.Context(), bound)
			page, err := reader.Scan(ctx, "web", base.Add(time.Hour), store.Page{Limit: size, Cursor: cursor})

			cancel()
			require.NoError(t, err, "page size %d", size)

			for _, one := range page.Keys {
				got = append(got, one.Key)
			}

			if page.Next == "" {
				break
			}

			cursor = page.Next
		}

		assert.Equal(t, want, got, "page size %d", size)
	}
}

func TestStore_LazyExpiryEmulator(t *testing.T) {
	t.Parallel()

	tbl, reader, seed := readPair(t, 0)
	hour := time.Date(2099, 6, 15, 3, 0, 0, 0, time.UTC)
	gone := readNow().Unix() - 1

	seed.Add(usage.Flag{FlagSet: "web", Key: liveFlag}, hour, 4)
	tbl.put(t, lastRow("web", goneFlag, hour.Unix(), gone))
	expired := dynamoschema.HourPK("web", hour, dynamoschema.Shard(goneFlag))
	tbl.put(t, map[string]types.AttributeValue{
		"pk": strAttr(expired), "sk": strAttr(dynamoschema.CounterSK(strings.Repeat("0", 32), 0)),
		"c":   &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{goneFlag: numAttr(9)}},
		"v":   numAttr(1),
		"exp": numAttr(gone),
	})

	require.NotNil(t, tbl.get(t, expired, strings.Repeat("0", 32)), "the item is still in the table")

	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()

	series, err := reader.Counts(ctx, "web", store.Hour, hour, hour.Add(time.Hour), nil)
	require.NoError(t, err)
	require.Len(t, series, 1)
	assert.Equal(t, liveFlag, series[0].Key)

	named, err := reader.Counts(ctx, "web", store.Hour, hour, hour.Add(time.Hour), []string{goneFlag, liveFlag})
	require.NoError(t, err)
	assert.EqualValues(t, 0, named[0].Buckets[0].Count)
	assert.EqualValues(t, 4, named[1].Buckets[0].Count)

	last, err := reader.LastUsed(ctx, "web", []string{goneFlag, liveFlag})
	require.NoError(t, err)
	assert.False(t, last[0].Seen)
	assert.True(t, last[1].Seen)

	page, err := reader.Scan(ctx, "web", hour.Add(time.Hour), store.Page{})
	require.NoError(t, err)
	require.Len(t, page.Keys, 1)
	assert.Equal(t, liveFlag, page.Keys[0].Key)
}
