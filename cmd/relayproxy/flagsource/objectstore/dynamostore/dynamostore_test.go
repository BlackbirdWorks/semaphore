package dynamostore_test

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/dynamostore"
	"github.com/blackbirdworks/semaphore/testhelpers/dynamofake"
)

// goffItems are the items of a table of flags, in the typed form of DynamoDB, and the flag set file they make.
func goffItems() []string {
	return []string{
		`{"flag":{"S":"zeta"},"variations":{"M":{"on":{"BOOL":true}}},` +
			`"defaultRule":{"M":{"variation":{"S":"on"}}}}`,
		`{"flag":{"S":"alpha"},"percentage":{"N":"12.50"},"off":{"BOOL":false},` +
			`"steps":{"L":[{"N":"1"},{"N":"2"},{"S":"three"},{"NULL":true}]}}`,
	}
}

// goffBody is the flag set file of the items of goffItems.
func goffBody() string { return goffWant }

const goffWant = `{"alpha":{"off":false,"percentage":12.50,"steps":[1,2,"three",null]},` +
	`"zeta":{"defaultRule":{"variation":"on"},"variations":{"on":true}}}`

func TestStore_Get(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr  error
		name     string
		wantBody string
		items    []string
		missing  bool
	}{
		{name: "goff-shaped table", items: goffItems(), wantBody: goffWant},
		{name: "an empty table is the empty flag set", items: nil, wantBody: `{}`},
		{name: "a missing table is not found", missing: true, wantErr: objectstore.ErrNotFound},
		{
			name: "numbers keep their literal",
			items: []string{
				`{"flag":{"S":"n"},"big":{"N":"123456789012345678901234567890.5"},"exp":{"N":"1E+2"},"neg":{"N":"-0.10"}}`,
			},
			wantBody: `{"n":{"big":123456789012345678901234567890.5,"exp":1E+2,"neg":-0.10}}`,
		},
		{
			name: "sets are sorted arrays, maps have their names in order",
			items: []string{
				`{"flag":{"S":"s"},"tags":{"SS":["b","a","c"]},"nums":{"NS":["10","2","1.5"]},` +
					`"m":{"M":{"z":{"S":"1"},"a":{"S":"2"}}}}`,
			},
			wantBody: `{"s":{"m":{"a":"2","z":"1"},"nums":[1.5,10,2],"tags":["a","b","c"]}}`,
		},
		{
			name:     "an item without a flag attribute or with one that is no string is left out",
			items:    []string{itemA, `{"x":{"S":"y"}}`, `{"flag":{"N":"1"}}`},
			wantBody: wantOneFlag,
		},
		{
			name: "an item with a binary attribute is left out",
			items: []string{
				itemA,
				`{"flag":{"S":"b"},"blob":{"B":"AAEC"}}`,
				`{"flag":{"S":"c"},"blobs":{"BS":["AAEC"]}}`,
			},
			wantBody: wantOneFlag,
		},
		{
			name: "a name used twice keeps the greater definition whatever the order",
			items: []string{
				`{"flag":{"S":"a"},"v":{"S":"1"}}`,
				`{"flag":{"S":"a"},"v":{"S":"2"}}`,
				`{"flag":{"S":"a"},"v":{"S":"0"}}`,
			},
			wantBody: `{"a":{"v":"2"}}`,
		},
		{
			name:     "a string with a quote and a non-ASCII letter is escaped",
			items:    []string{`{"flag":{"S":"q\"é"},"text":{"S":"a\"b\\cé"}}`},
			wantBody: `{"q\"é":{"text":"a\"b\\cé"}}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv, store := fakeStore(t)
			if !tt.missing {
				srv.SetTable(table, tt.items...)
			}

			obj, err := read(t.Context(), store, keyFlags, "")
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantBody, string(obj.Bytes))

			sum := sha256.Sum256([]byte(tt.wantBody))
			assert.Equal(t, hex.EncodeToString(sum[:]), obj.ETag)
			assert.True(t, obj.Modified.IsZero())
		})
	}
}

func TestStore_Get_Order(t *testing.T) {
	t.Parallel()

	items := goffItems()
	reversed := []string{items[1], items[0]}

	first, storeFirst := fakeStore(t)
	second, storeSecond := fakeStore(t)

	first.SetTable(table, items...)
	second.SetTable(table, reversed...)

	one, err := read(t.Context(), storeFirst, keyFlags, "")
	require.NoError(t, err)

	two, err := read(t.Context(), storeSecond, keyFlags, "")
	require.NoError(t, err)

	assert.Equal(t, goffBody(), string(one.Bytes))
	assert.Equal(t, one.Bytes, two.Bytes)
	assert.Equal(t, one.ETag, two.ETag)
}

func TestStore_Get_Conditional(t *testing.T) {
	t.Parallel()

	srv, store := fakeStore(t)
	srv.SetTable(table, goffItems()...)

	obj, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)

	_, err = read(t.Context(), store, keyFlags, obj.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)

	srv.SetTable(table, goffItems()[0])

	changed, err := read(t.Context(), store, keyFlags, obj.ETag)
	require.NoError(t, err)
	assert.NotEqual(t, obj.ETag, changed.ETag)
	assert.Contains(t, string(changed.Bytes), `"zeta"`)
	assert.NotContains(t, string(changed.Bytes), `"alpha"`)
}

func TestStore_Get_Pages(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		items        int
		pageSize     int
		wantRequests int
	}{
		{name: "one page", items: 3, pageSize: 10, wantRequests: 1},
		{name: "several pages", items: 5, pageSize: 2, wantRequests: 3},
		{name: "an exact multiple of the page", items: 4, pageSize: 2, wantRequests: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv, store := fakeStore(t)
			srv.SetPageSize(tt.pageSize)

			var want strings.Builder

			items := make([]string, 0, tt.items)

			want.WriteString("{")

			for i := range tt.items {
				name := "f" + strconv.Itoa(i)
				items = append(items, `{"flag":{"S":"`+name+`"}}`)

				if i > 0 {
					want.WriteString(",")
				}

				want.WriteString(`"` + name + `":{}`)
			}

			want.WriteString("}")
			srv.SetTable(table, items...)

			obj, err := read(t.Context(), store, keyFlags, "")
			require.NoError(t, err)
			assert.Equal(t, want.String(), string(obj.Bytes))

			requests := srv.Requests()
			require.Len(t, requests, tt.wantRequests)

			for i, req := range requests {
				assert.Equal(t, table, req.Table)
				assert.True(t, req.ConsistentRead, "the scan is a consistent read")
				assert.Equal(t, i > 0, req.Continued)
			}
		})
	}
}

func TestStore_Get_Limit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr      error
		name         string
		limit        int64
		wantRequests int
	}{
		{name: "the file fits", limit: 1 << 20, wantRequests: 5},
		{
			name: "a sum that is equal to the limit does not stop the read", limit: 11, wantRequests: 2,
			wantErr: objectstore.ErrTooLarge,
		},
		{
			name: "the read stops at the page that goes over the limit", limit: 20, wantRequests: 2,
			wantErr: objectstore.ErrTooLarge,
		},
		{name: "a zero limit stops at the first item", limit: 0, wantRequests: 1, wantErr: objectstore.ErrTooLarge},
		{name: "a negative limit is a zero one", limit: -5, wantRequests: 1, wantErr: objectstore.ErrTooLarge},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv, store := fakeStore(t)
			srv.SetPageSize(1)

			items := make([]string, 0, 5)
			for i := range 5 {
				items = append(items, `{"flag":{"S":"flag-`+strconv.Itoa(i)+`"}}`)
			}

			srv.SetTable(table, items...)

			_, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyFlags, Limit: tt.limit})
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			assert.Len(t, srv.Requests(), tt.wantRequests)
		})
	}
}

func TestStore_Get_ExactLimit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		limit   int64
	}{
		{name: "the file is as long as the limit", limit: int64(len(wantOneFlag))},
		{
			name:    "the file is one byte over the limit",
			limit:   int64(len(wantOneFlag)) - 1,
			wantErr: objectstore.ErrTooLarge,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv, store := fakeStore(t)
			srv.SetTable(table, itemA)

			obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyFlags, Limit: tt.limit})
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, int64(len(wantOneFlag)), int64(len(obj.Bytes)))
		})
	}
}

func TestStore_Get_Key(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		key        string
		version    string
		wantTable  string
		wantDenied bool
		wantMissed bool
	}{
		{name: "a table and the suffix", key: keyFlags, wantTable: table},
		{name: "dots, dashes and underscores", key: "my-app_flags.v2.json", wantTable: "my-app_flags.v2"},
		{name: "no suffix", key: table, wantDenied: true},
		{name: "a yaml suffix", key: "flags.yaml", wantDenied: true},
		{name: "a path", key: "dir/flags.json", wantDenied: true},
		{name: "a dotdot", key: "../flags.json", wantDenied: true},
		{name: "a name that is too short", key: "ab.json", wantDenied: true},
		{name: "an empty name", key: ".json", wantDenied: true},
		{name: "a space", key: "my flags.json", wantDenied: true},
		{name: "a version is never there", key: "flags.json", version: "v1", wantMissed: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv, store := fakeStore(t)
			if tt.wantTable != "" {
				srv.SetTable(tt.wantTable, itemA)
			}

			_, err := store.Get(t.Context(), objectstore.GetRequest{Key: tt.key, VersionID: tt.version, Limit: limit})

			switch {
			case tt.wantDenied:
				fetch, isFetch := errAsFetch(err)
				require.True(t, isFetch)
				assert.Equal(t, objectstore.ReasonDenied, fetch.Reason)
				require.ErrorIs(t, err, dynamostore.ErrKeyRefused)
				assert.Empty(t, srv.Requests(), "no request for a key that names no table")
			case tt.wantMissed:
				require.ErrorIs(t, err, objectstore.ErrNotFound)
				assert.Empty(t, srv.Requests())
			default:
				require.NoError(t, err)
				require.Len(t, srv.Requests(), 1)
				assert.Equal(t, tt.wantTable, srv.Requests()[0].Table)
			}
		})
	}
}

func TestTableOf(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		key       string
		wantTable string
		wantOK    bool
	}{
		{name: "valid", key: "flags.json", wantTable: "flags", wantOK: true},
		{name: "no suffix", key: "flags"},
		{name: "invalid character", key: "fl$ags.json"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, ok := dynamostore.TableOf(tt.key)
			assert.Equal(t, tt.wantOK, ok)

			if ok {
				assert.Equal(t, tt.wantTable, got)
			}
		})
	}
}

func TestStore_Get_Failures(t *testing.T) {
	t.Parallel()

	arn := "arn:aws:dynamodb:us-east-1:123456789012:table/flags"

	tests := []struct {
		wantCause     error
		name          string
		wantReason    string
		failure       dynamofake.Failure
		wantRetryable bool
		wantThrottled bool
	}{
		{
			name: "throttled by the provisioned throughput",
			failure: dynamofake.Failure{
				Status:  400,
				Code:    "ProvisionedThroughputExceededException",
				Message: arn,
			},
			wantCause:     dynamostore.ErrThrottled,
			wantReason:    objectstore.ReasonError,
			wantRetryable: true,
			wantThrottled: true,
		},
		{
			name:          "throttled by the request rate",
			failure:       dynamofake.Failure{Status: 400, Code: "ThrottlingException", Message: arn},
			wantCause:     dynamostore.ErrThrottled,
			wantReason:    objectstore.ReasonError,
			wantRetryable: true,
			wantThrottled: true,
		},
		{
			name:          "too many requests",
			failure:       dynamofake.Failure{Status: 429, Code: "SomethingElse", Message: arn},
			wantCause:     dynamostore.ErrThrottled,
			wantReason:    objectstore.ReasonError,
			wantRetryable: true,
			wantThrottled: true,
		},
		{
			name:      "a server error may pass",
			failure:   dynamofake.Failure{Status: 500, Code: "InternalServerError", Message: arn},
			wantCause: dynamostore.ErrUnavailable, wantReason: objectstore.ReasonError, wantRetryable: true,
		},
		{
			name:      "the service is unavailable",
			failure:   dynamofake.Failure{Status: 503, Code: "ServiceUnavailable", Message: arn},
			wantCause: dynamostore.ErrUnavailable, wantReason: objectstore.ReasonError, wantRetryable: true,
		},
		{
			name: "a permission is refused",
			failure: dynamofake.Failure{
				Status: 400, Code: "AccessDeniedException",
				Message: "User: arn:aws:iam::123456789012:user/x is not authorized on " + arn,
			},
			wantCause: dynamostore.ErrAccessRefused, wantReason: objectstore.ReasonDenied,
		},
		{
			name:          "throttled by the throttled code",
			failure:       dynamofake.Failure{Status: 400, Code: "ThrottledException", Message: arn},
			wantCause:     dynamostore.ErrThrottled,
			wantReason:    objectstore.ReasonError,
			wantRetryable: true,
			wantThrottled: true,
		},
		{
			name:          "throttled by the too many requests code",
			failure:       dynamofake.Failure{Status: 400, Code: "TooManyRequestsException", Message: arn},
			wantCause:     dynamostore.ErrThrottled,
			wantReason:    objectstore.ReasonError,
			wantRetryable: true,
			wantThrottled: true,
		},
		{
			name:      "an unauthorized code is refused",
			failure:   dynamofake.Failure{Status: 400, Code: "UnauthorizedException", Message: arn},
			wantCause: dynamostore.ErrAccessRefused, wantReason: objectstore.ReasonDenied,
		},
		{
			name:      "an access denied code is refused",
			failure:   dynamofake.Failure{Status: 400, Code: "AccessDenied", Message: arn},
			wantCause: dynamostore.ErrAccessRefused, wantReason: objectstore.ReasonDenied,
		},
		{
			name:      "an expired token is refused",
			failure:   dynamofake.Failure{Status: 400, Code: "ExpiredTokenException", Message: arn},
			wantCause: dynamostore.ErrAccessRefused, wantReason: objectstore.ReasonDenied,
		},
		{
			name:      "a forbidden answer is refused",
			failure:   dynamofake.Failure{Status: 403, Code: "Whatever", Message: arn},
			wantCause: dynamostore.ErrAccessRefused, wantReason: objectstore.ReasonDenied,
		},
		{
			name:      "a request that is not valid does not pass by a retry",
			failure:   dynamofake.Failure{Status: 400, Code: "ValidationException", Message: arn},
			wantCause: dynamostore.ErrRequestRefused, wantReason: objectstore.ReasonDenied,
		},
		{
			name:      "a code that is no plain identifier is not repeated",
			failure:   dynamofake.Failure{Status: 400, Code: "Bad Code <" + arn + ">", Message: arn},
			wantCause: dynamostore.ErrRequestRefused, wantReason: objectstore.ReasonDenied,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv, store := fakeStore(t)
			srv.SetTable(table, itemA)
			srv.Fail(tt.failure)

			_, err := read(t.Context(), store, keyFlags, "")
			require.ErrorIs(t, err, tt.wantCause)

			fetch, isFetch := errAsFetch(err)
			require.True(t, isFetch)
			assert.Equal(t, tt.wantReason, fetch.Reason)
			assert.Equal(t, tt.wantRetryable, fetch.Retryable)
			assert.Equal(t, tt.wantThrottled, fetch.Throttled)

			text := err.Error()

			leaks := []string{"123456789012", "arn:", srv.URL(), "127.0.0.1", table, accessKey, secretKey, "RequestID"}
			for _, leak := range leaks {
				assert.NotContains(t, text, leak)
			}

			assert.Len(t, srv.Requests(), 1, "the store sends one request and adds no retry of its own")
		})
	}
}

func TestStore_Get_Retry(t *testing.T) {
	t.Parallel()

	throttle := dynamofake.Failure{Status: 400, Code: "ProvisionedThroughputExceededException", Message: "slow"}

	tests := []struct {
		name         string
		wantBody     string
		failures     int
		wantRequests int
		wantThrottle bool
	}{
		{name: "one attempt: the throttle is the answer", failures: 5, wantRequests: 1, wantThrottle: true},
		{name: "two attempts: the retry of the SDK passes", failures: 1, wantRequests: 2, wantBody: wantOneFlag},
		{name: "two attempts: both throttled", failures: 5, wantRequests: 2, wantThrottle: true},
	}

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := dynamofake.New(t)
			srv.SetTable(table, itemA)

			set := settings{retry: fastRetry()}
			if i == 0 {
				set.retry.MaxAttempts = 1
			}

			store := dynamostore.New(factoryOn(t, srv.URL(), set), connName, nil)

			for range tt.failures {
				srv.Fail(throttle)
			}

			obj, err := read(t.Context(), store, keyFlags, "")
			assert.Len(t, srv.Requests(), tt.wantRequests)

			if tt.wantThrottle {
				require.ErrorIs(t, err, dynamostore.ErrThrottled)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantBody, string(obj.Bytes))
		})
	}
}

func TestStore_Get_Credentials(t *testing.T) {
	t.Parallel()

	srv := dynamofake.New(t)
	srv.SetTable(table, itemA)
	srv.RequireAccessKey(accessKey)

	good := dynamostore.New(factoryOn(t, srv.URL(), settings{}), connName, nil)
	bad := dynamostore.New(factoryOn(t, srv.URL(), settings{accessKey: "AKIAWRONGKEY000002"}), connName, nil)

	_, err := read(t.Context(), good, keyFlags, "")
	require.NoError(t, err)

	_, err = read(t.Context(), bad, keyFlags, "")
	require.ErrorIs(t, err, dynamostore.ErrAccessRefused)

	fetch, isFetch := errAsFetch(err)
	require.True(t, isFetch)
	assert.Equal(t, objectstore.ReasonDenied, fetch.Reason)
	assert.False(t, fetch.Retryable)

	for _, leak := range []string{"AKIAWRONGKEY000002", accessKey, secretKey, srv.URL(), "token"} {
		assert.NotContains(t, err.Error(), leak)
	}

	assert.Equal(t, "AKIAWRONGKEY000002", srv.Requests()[1].AccessKey)
}

func TestStore_Get_ErrorCode(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("A", 64)

	tests := []struct {
		name     string
		code     string
		wantText string
		wantNot  string
	}{
		{name: "a code of the longest length is kept", code: long, wantText: "(" + long + ")"},
		{name: "a code that is one byte longer is dropped", code: long + "A", wantNot: long},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv, store := fakeStore(t)
			srv.SetTable(table, itemA)
			srv.Fail(dynamofake.Failure{Status: 400, Code: tt.code, Message: "x"})

			_, err := read(t.Context(), store, keyFlags, "")
			require.ErrorIs(t, err, dynamostore.ErrRequestRefused)

			if tt.wantText != "" {
				assert.Contains(t, err.Error(), tt.wantText)
			}

			if tt.wantNot != "" {
				assert.NotContains(t, err.Error(), tt.wantNot)
			}
		})
	}
}

// nested is an item whose definition has a map in a map, depth levels deep.
func nested(depth int) string {
	return `{"flag":{"S":"deep"},"m":` + strings.Repeat(`{"M":{"m":`, depth-1) + `{"M":{"x":{"S":"1"}}}` +
		strings.Repeat("}}", depth-1) + "}"
}

func TestStore_Get_Depth(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		item     string
		wantBody string
	}{
		{name: "63 maps in each other are served", item: nested(63), wantBody: "deep"},
		{name: "64 maps in each other are left out", item: nested(64), wantBody: "{}"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv, store := fakeStore(t)
			srv.SetTable(table, tt.item)

			obj, err := read(t.Context(), store, keyFlags, "")
			require.NoError(t, err)

			if tt.wantBody == "{}" {
				assert.Equal(t, "{}", string(obj.Bytes))

				return
			}

			assert.Contains(t, string(obj.Bytes), `"deep"`)
		})
	}
}

// The definition of a flag name that is read twice and loses still counts toward the limit, whatever the order of the
// two items: the limit is on what the relay read, and the answer does not depend on the order of the scan.
func TestStore_Get_DuplicatesCountForTheLimit(t *testing.T) {
	t.Parallel()

	big := `{"flag":{"S":"a"},"v":{"S":"` + strings.Repeat("x", 100) + `"}}`
	small := `{"flag":{"S":"a"},"v":{"S":"z"}}`

	tests := []struct {
		wantErr error
		name    string
		items   []string
		limit   int64
	}{
		{name: "the bigger first, all of it fits", items: []string{big, small}, limit: 125},
		{name: "the smaller first, all of it fits", items: []string{small, big}, limit: 125},
		{
			name:    "the bigger first, one byte over",
			items:   []string{big, small},
			limit:   124,
			wantErr: objectstore.ErrTooLarge,
		},
		{
			name:    "the smaller first, one byte over",
			items:   []string{small, big},
			limit:   124,
			wantErr: objectstore.ErrTooLarge,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv, store := fakeStore(t)
			srv.SetPageSize(1)
			srv.SetTable(table, tt.items...)

			obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyFlags, Limit: tt.limit})
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.JSONEq(t, `{"a":{"v":"z"}}`, string(obj.Bytes), "the greater definition wins")
		})
	}
}
