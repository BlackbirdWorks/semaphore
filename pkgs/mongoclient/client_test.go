package mongoclient_test

import (
	"maps"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/blackbirdworks/semaphore/internal/testsecret"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/pkgs/mongoclient"
	"github.com/blackbirdworks/semaphore/pkgs/optyaml"
)

const (
	keyMaxPoolSize      = "maxPoolSize"
	keyMinPoolSize      = "minPoolSize"
	keyConnectTimeout   = "connectTimeout"
	keyCompressors      = "compressors"
	compZstd            = "zstd"
	wantUnknownKey      = "unknown key"
	wantMinAboveMaxErr  = "client.minPoolSize: invalid client setting: expected at most maxPoolSize"
	uriMaxPoolUnlimited = "mongodb://127.0.0.1:27017/?maxPoolSize=0&minPoolSize=2"
	uriMaxPool200       = "mongodb://127.0.0.1:27017/?maxPoolSize=200"
)

func TestApplyClient(t *testing.T) {
	t.Parallel()

	tests := []struct {
		uri     string
		raw     map[string]any
		check   func(t *testing.T, opts *options.ClientOptions)
		name    string
		wantErr string
	}{
		{
			name: "none",
			check: func(t *testing.T, opts *options.ClientOptions) {
				t.Helper()
				assert.Nil(t, opts.MaxPoolSize)
				assert.Equal(t, 7*time.Second, *opts.ConnectTimeout)
			},
		},
		{
			name: "all fields",
			raw: map[string]any{
				keyMaxPoolSize:      16,
				keyMinPoolSize:      2,
				"maxConnecting":     4,
				"maxConnIdleTime":   "2m",
				keyConnectTimeout:   "5s",
				"heartbeatInterval": "15s",
				keyCompressors:      []any{compZstd, "zlib"},
			},
			check: func(t *testing.T, opts *options.ClientOptions) {
				t.Helper()
				require.NotNil(t, opts.MaxPoolSize)
				assert.Equal(t, uint64(16), *opts.MaxPoolSize)
				require.NotNil(t, opts.MinPoolSize)
				assert.Equal(t, uint64(2), *opts.MinPoolSize)
				require.NotNil(t, opts.MaxConnecting)
				assert.Equal(t, uint64(4), *opts.MaxConnecting)
				require.NotNil(t, opts.MaxConnIdleTime)
				assert.Equal(t, 2*time.Minute, *opts.MaxConnIdleTime)
				require.NotNil(t, opts.ConnectTimeout)
				assert.Equal(t, 5*time.Second, *opts.ConnectTimeout)
				require.NotNil(t, opts.HeartbeatInterval)
				assert.Equal(t, 15*time.Second, *opts.HeartbeatInterval)
				assert.Equal(t, []string{compZstd, "zlib"}, opts.Compressors)
			},
		},
		{
			name: "partial leaves URI setting intact",
			raw:  map[string]any{keyMaxPoolSize: 8},
			check: func(t *testing.T, opts *options.ClientOptions) {
				t.Helper()
				require.NotNil(t, opts.MaxPoolSize)
				assert.Equal(t, uint64(8), *opts.MaxPoolSize)
				assert.Equal(t, 7*time.Second, *opts.ConnectTimeout)
			},
		},
		{
			name:    "unknown hosts",
			raw:     map[string]any{"hosts": []any{"evil:27017"}},
			wantErr: "client.hosts: invalid client setting: unknown key",
		},
		{
			name:    "unknown auth",
			raw:     map[string]any{"auth": map[string]any{"password": testsecret.Decode("c2VjcmV0")}},
			wantErr: wantUnknownKey,
		},
		{name: "unknown tls", raw: map[string]any{"tlsConfig": map[string]any{}}, wantErr: wantUnknownKey},
		{name: "unknown readPreference", raw: map[string]any{"readPreference": "secondary"}, wantErr: wantUnknownKey},
		{
			name:    "maxPoolSize out of range",
			raw:     map[string]any{keyMaxPoolSize: 1000},
			wantErr: "expected an integer from 1 to 256",
		},
		{
			name:    "maxPoolSize zero",
			raw:     map[string]any{keyMaxPoolSize: 0},
			wantErr: "expected an integer from 1 to 256",
		},
		{
			name:    "min above max",
			raw:     map[string]any{keyMaxPoolSize: 2, keyMinPoolSize: 3},
			wantErr: wantMinAboveMaxErr,
		},
		{
			name: "uri unlimited maxPoolSize preserved",
			uri:  uriMaxPoolUnlimited,
			raw:  map[string]any{keyConnectTimeout: "5s"},
			check: func(t *testing.T, opts *options.ClientOptions) {
				t.Helper()
				require.NotNil(t, opts.MaxPoolSize)
				assert.Equal(t, uint64(0), *opts.MaxPoolSize)
				require.NotNil(t, opts.MinPoolSize)
				assert.Equal(t, uint64(2), *opts.MinPoolSize)
				assert.Equal(t, 5*time.Second, *opts.ConnectTimeout)
			},
		},
		{
			name: "uri higher maxPoolSize permits larger minPoolSize",
			uri:  uriMaxPool200,
			raw:  map[string]any{keyMinPoolSize: 150},
			check: func(t *testing.T, opts *options.ClientOptions) {
				t.Helper()
				require.NotNil(t, opts.MaxPoolSize)
				assert.Equal(t, uint64(200), *opts.MaxPoolSize)
				require.NotNil(t, opts.MinPoolSize)
				assert.Equal(t, uint64(150), *opts.MinPoolSize)
			},
		},
		{
			name:    "min exceeds driver default maxPoolSize",
			raw:     map[string]any{keyMinPoolSize: 150},
			wantErr: wantMinAboveMaxErr,
		},
		{
			name:    "bad connectTimeout",
			raw:     map[string]any{keyConnectTimeout: "10ms"},
			wantErr: "expected a duration from 1s to 1m0s",
		},
		{
			name:    "bad compressor",
			raw:     map[string]any{keyCompressors: []any{"gzip"}},
			wantErr: "client.compressors[0]: invalid client setting: expected one of snappy, zlib, zstd",
		},
		{
			name:    "duplicate compressor",
			raw:     map[string]any{keyCompressors: []any{compZstd, compZstd}},
			wantErr: "client.compressors[1]: invalid client setting: duplicate compressor",
		},
		{
			name:    "wrong type",
			raw:     map[string]any{keyMaxPoolSize: "4"},
			wantErr: "client.maxPoolSize: invalid client setting: expected a non-negative integer",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			uri := plainURI
			if tt.uri != "" {
				uri = tt.uri
			}

			opts := options.Client().ApplyURI(uri).SetConnectTimeout(7 * time.Second)
			err := mongoclient.ApplyClient(opts, tt.raw)

			if tt.wantErr != "" {
				require.ErrorIs(t, err, optyaml.ErrSetting)
				require.ErrorContains(t, err, tt.wantErr)
				assert.NotContains(t, err.Error(), "evil:27017")
				assert.NotContains(t, err.Error(), "secret")
				assert.NotContains(t, err.Error(), "gzip")
				assert.Nil(t, opts.MaxPoolSize, "all or nothing")
				assert.Equal(t, 7*time.Second, *opts.ConnectTimeout, "all or nothing")

				return
			}

			require.NoError(t, err)
			tt.check(t, opts)
		})
	}
}

func TestCheckSettings(t *testing.T) {
	t.Parallel()

	tests := []struct {
		raw     map[string]any
		name    string
		wantErr string
	}{
		{name: "empty"},
		{name: "valid", raw: map[string]any{keyMaxPoolSize: 10, keyConnectTimeout: "5s"}},
		{name: "minPoolSize alone allowed without URI", raw: map[string]any{keyMinPoolSize: 150}},
		{
			name:    "invalid key",
			raw:     map[string]any{"bogus": 1},
			wantErr: "client.bogus: invalid client setting: unknown key",
		},
		{
			name:    "min exceeds explicit max",
			raw:     map[string]any{keyMinPoolSize: 150, keyMaxPoolSize: 100},
			wantErr: wantMinAboveMaxErr,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := mongoclient.CheckSettings(tt.raw)
			if tt.wantErr != "" {
				require.ErrorIs(t, err, optyaml.ErrSetting)
				assert.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
		})
	}
}

func TestClientPolicy_ClassifiesEveryCredentialField(t *testing.T) {
	t.Parallel()

	unclassified, stale := optyaml.Unclassified(
		reflect.TypeFor[mongoclient.ClientSettings](), mongoclient.ClientPolicy(),
	)

	assert.Empty(t, unclassified)
	assert.Empty(t, stale)
}

func TestClientPolicy_BoundsAreSafe(t *testing.T) {
	t.Parallel()

	policy := mongoclient.ClientPolicy()

	unbounded, stale := optyaml.Unbounded(reflect.TypeFor[mongoclient.ClientSettings](), policy)
	assert.Empty(t, unbounded, "give these numeric fields a range in ClientPolicy")
	assert.Empty(t, stale)

	for _, path := range slices.Sorted(maps.Keys(policy.Bounds)) {
		bound := policy.Bounds[path]

		for name, value := range map[string]int64{"minimum": bound.Min, "maximum": bound.Max} {
			t.Run(path+" "+name, func(t *testing.T) {
				t.Parallel()

				var given any = value

				field, ok := reflect.TypeFor[mongoclient.ClientSettings]().FieldByName(path)
				require.True(t, ok)

				if field.Type == reflect.TypeFor[time.Duration]() {
					given = time.Duration(value).String()
				}

				raw := map[string]any{path: given}
				if path == "MinPoolSize" {
					raw["MaxPoolSize"] = int64(256)
				}

				require.NoError(t, mongoclient.CheckSettings(raw))
			})
		}
	}
}
