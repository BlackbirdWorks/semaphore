package bootstrap_test

import (
	"bytes"
	jsonv2 "encoding/json/v2"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	addressPath  = "connections.v.addresses[0]"
	segmentsHead = "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"h:1\"]}\n" +
		"  r: {type: redis, addresses: [\"h:1\"]}\n"
	dbPath = "connections.v.db"
)

func TestSegmentConfigErrors(t *testing.T) {
	t.Parallel()

	runParseErrors(t, []parseErrorCase{
		{
			name:    "definitions are not part of the bootstrap file",
			doc:     segmentsHead + "segments:\n  definitions: {}\n",
			wantErr: bootstrap.ErrUnknownKey, wantPath: "segments.definitions", wantLine: 6,
		},
		{
			name:    "a misspelled readiness setting",
			doc:     segmentsHead + "segments:\n  waitForStore: false\n",
			wantErr: bootstrap.ErrUnknownKey, wantPath: "segments.waitForStore", wantLine: 6,
		},
		{
			name:    "invalid normalization",
			doc:     segmentsHead + "segments:\n  resolver:\n    default: {normalize: upper}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "segments.resolver.default.normalize", wantLine: 7,
		},
		{
			name:    "zero shards",
			doc:     segmentsHead + "segments:\n  lru: {shards: 0}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "segments.lru.shards", wantLine: 6,
		},
		{
			name:    "zero call timeout",
			doc:     segmentsHead + "segments:\n  resolver: {callTimeout: 0s}\n",
			wantErr: bootstrap.ErrInvalidDuration, wantPath: "segments.resolver.callTimeout", wantLine: 6,
		},
		{
			name:    "negative ttl",
			doc:     segmentsHead + "segments:\n  lru: {ttl: -1s}\n",
			wantErr: bootstrap.ErrInvalidDuration, wantPath: "segments.lru.ttl", wantLine: 6,
		},
		{
			name:    "zero max entries",
			doc:     segmentsHead + "segments:\n  lru: {maxEntries: 0}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "segments.lru.maxEntries", wantLine: 6,
		},
		{
			name:    "a misspelled lru key",
			doc:     segmentsHead + "segments:\n  lru: {ttls: 1s}\n",
			wantErr: bootstrap.ErrUnknownKey, wantPath: "segments.lru.ttls", wantLine: 6,
		},
		{
			name:    "lru that is a word",
			doc:     segmentsHead + "segments:\n  lru: maybe\n",
			wantErr: bootstrap.ErrInvalidSegmentsLRU, wantPath: "segments.lru", wantLine: 6,
		},
		{
			name:    "the old ttl key is unknown",
			doc:     segmentsHead + "segments:\n  resolver:\n    default: {ttl: 30s}\n",
			wantErr: bootstrap.ErrUnknownKey, wantPath: "segments.resolver.default.ttl", wantLine: 7,
		},
		{
			name:    "the old noCache key is unknown",
			doc:     segmentsHead + "segments:\n  resolver:\n    default: {noCache: true}\n",
			wantErr: bootstrap.ErrUnknownKey, wantPath: "segments.resolver.default.noCache", wantLine: 7,
		},
		{
			name:    "zero max overdue",
			doc:     segmentsHead + "segments:\n  resolver: {maxOverdue: 0}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "segments.resolver.maxOverdue", wantLine: 6,
		},
		{
			name:    "zero max id bytes",
			doc:     segmentsHead + "segments:\n  resolver: {maxIdBytes: 0}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "segments.resolver.maxIdBytes", wantLine: 6,
		},
	})
}

func TestStoreConnectionErrors(t *testing.T) {
	t.Parallel()

	runParseErrors(t, []parseErrorCase{
		{
			name:    "inline password",
			doc:     "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"h:1\"], password: hunter2}\n",
			wantErr: bootstrap.ErrInlineSecret, wantPath: "connections.v.password", wantLine: 3,
		},
		{
			name:    "no address",
			doc:     "version: 2\nconnections:\n  v: {type: redis}\n",
			wantErr: bootstrap.ErrMissingValue, wantPath: "connections.v.addresses", wantLine: 3,
		},
		{
			name:    "address without port",
			doc:     "version: 2\nconnections:\n  v: {type: redis, addresses: [host]}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: addressPath, wantLine: 3,
		},
		{
			name:    "credentials in the address",
			doc:     "version: 2\nconnections:\n  v: {type: redis, addresses: [\"u:pw@host:1\"]}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: addressPath, wantLine: 3,
		},
		{
			name:    "duplicate address",
			doc:     "version: 2\nconnections:\n  v: {type: redis, addresses: [\"h:1\", \"h:1\"]}\n",
			wantErr: bootstrap.ErrDuplicateName, wantPath: "connections.v.addresses[1]", wantLine: 3,
		},
		{
			name:    "bad pipelining",
			doc:     "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"h:1\"], pipelining: never}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "connections.v.pipelining", wantLine: 3,
		},
		{
			name:    "negative blocking pipeline",
			doc:     "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"h:1\"], blockingPipeline: -1}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "connections.v.blockingPipeline", wantLine: 3,
		},
		{
			name:    "valkey io timeout below the bound",
			doc:     "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"h:1\"], timeouts: {io: 1ms}}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: ioPath, wantLine: 3,
		},
		{
			name:    "valkey io timeout just below the lower bound",
			doc:     "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"h:1\"], timeouts: {io: 999ms}}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: ioPath, wantLine: 3,
		},
		{
			name:    "valkey io timeout above the bound",
			doc:     "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"h:1\"], timeouts: {io: 2m}}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: ioPath, wantLine: 3,
		},
		{
			name: "valkey io timeout below the lookup timeout",
			doc: "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"h:1\"], lookupTimeout: 3s," +
				" timeouts: {io: 2s}}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: ioPath, wantLine: 3,
		},
		{
			name:    "redis key on a valkey connection",
			doc:     "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"h:1\"], poolSize: 3}\n",
			wantErr: bootstrap.ErrUnknownKey, wantPath: "connections.v.poolSize", wantLine: 3,
		},
		{
			name:    "database of a valkey cluster",
			doc:     "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"h:1\", \"h:2\"], db: 1}\n",
			wantErr: bootstrap.ErrNotAllowed, wantPath: dbPath, wantLine: 3,
		},
		{
			name:    "negative valkey database",
			doc:     "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"h:1\"], db: -1}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: dbPath, wantLine: 3,
		},
		{
			name:    "database of a cluster",
			doc:     "version: 2\nconnections:\n  v: {type: redis, addresses: [\"h:1\", \"h:2\"], db: 1}\n",
			wantErr: bootstrap.ErrNotAllowed, wantPath: dbPath, wantLine: 3,
		},
		{
			name:    "pool size",
			doc:     "version: 2\nconnections:\n  v: {type: redis, addresses: [\"h:1\"], poolSize: 0}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "connections.v.poolSize", wantLine: 3,
		},
		{
			name:    "max retries",
			doc:     "version: 2\nconnections:\n  v: {type: redis, addresses: [\"h:1\"], maxRetries: -2}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "connections.v.maxRetries", wantLine: 3,
		},
		{
			name:    "read timeout",
			doc:     "version: 2\nconnections:\n  v: {type: redis, addresses: [\"h:1\"], timeouts: {read: 0s}}\n",
			wantErr: bootstrap.ErrInvalidDuration, wantPath: "connections.v.timeouts.read", wantLine: 3,
		},
		{
			name:    "redis connect timeout just below the lower bound",
			doc:     "version: 2\nconnections:\n  v: {type: redis, addresses: [\"h:1\"], timeouts: {connect: 999ms}}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "connections.v.timeouts.connect", wantLine: 3,
		},
		{
			name:    "redis read timeout just below the lower bound",
			doc:     "version: 2\nconnections:\n  v: {type: redis, addresses: [\"h:1\"], timeouts: {read: 999ms}}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "connections.v.timeouts.read", wantLine: 3,
		},
		{
			name:    "redis write timeout just below the lower bound",
			doc:     "version: 2\nconnections:\n  v: {type: redis, addresses: [\"h:1\"], timeouts: {write: 999ms}}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "connections.v.timeouts.write", wantLine: 3,
		},
		{
			name:     "ca bundle without tls",
			doc:      "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"h:1\"], tls: {caBundleFile: /ca.pem}}\n",
			wantErr:  bootstrap.ErrNotAllowed,
			wantPath: "connections.v.tls.caBundleFile",
			wantLine: 3,
		},
		{
			name:     "two addresses and a single client",
			doc:      "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"h:1\", \"h:2\"], forceSingleClient: true}\n",
			wantErr:  bootstrap.ErrNotAllowed,
			wantPath: "connections.v.forceSingleClient",
			wantLine: 3,
		},
		{
			name:    "key prefix with white space",
			doc:     "version: 2\nconnections:\n  v: {type: redis, addresses: [\"h:1\"], keyPrefix: \"a b\"}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "connections.v.keyPrefix", wantLine: 3,
		},
		{
			name:    "server name without tls",
			doc:     "version: 2\nconnections:\n  v: {type: redis, addresses: [\"h:1\"], tls: {serverName: x}}\n",
			wantErr: bootstrap.ErrNotAllowed, wantPath: "connections.v.tls.serverName", wantLine: 3,
		},
		{
			name:    "negative database",
			doc:     "version: 2\nconnections:\n  v: {type: redis, addresses: [\"h:1\"], db: -1}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: dbPath, wantLine: 3,
		},
		{
			name:    "lookup timeout",
			doc:     "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"h:1\"], lookupTimeout: 0s}\n",
			wantErr: bootstrap.ErrInvalidDuration, wantPath: "connections.v.lookupTimeout", wantLine: 3,
		},
	})
}

// A rejected inline password is never part of the error text.
func TestStorePasswordIsNotInTheError(t *testing.T) {
	t.Parallel()

	const canary = "CANARY-store-password-71c2"

	_, err := bootstrap.Parse(
		[]byte("version: 2\nconnections:\n  v: {type: redis, addresses: [\"h:1\"], password: "+canary+"}\n"),
		nil, options(nil, nil, false))
	require.ErrorIs(t, err, bootstrap.ErrInlineSecret)
	assert.NotContains(t, err.Error(), canary)
}

func TestSegmentDefaults(t *testing.T) {
	t.Parallel()

	cfg, err := bootstrap.Parse([]byte(segmentsHead+"segments: {}\n"), nil, options(nil, nil, false))
	require.NoError(t, err)

	got := cfg.Segments
	require.NotNil(t, got)

	res := got.Resolver
	assert.Equal(t, bootstrap.Duration(bootstrap.DefaultSegmentCallTimeout), *res.CallTimeout)
	assert.Equal(t, bootstrap.Duration(bootstrap.DefaultSegmentShutdownGrace), *res.ShutdownGrace)
	assert.Equal(t, bootstrap.DefaultSegmentMaxOverdue, *res.MaxOverdue)
	assert.Equal(t, bootstrap.DefaultSegmentMaxIDBytes, *res.MaxIDBytes)
	assert.Equal(t, bootstrap.NormalizeNone, res.Default.Normalize)
	assert.Equal(t, bootstrap.Duration(bootstrap.DefaultSegmentTTL), *got.LRU.TTL)
	assert.Equal(t, bootstrap.Duration(bootstrap.DefaultSegmentNegativeTTL), *got.LRU.NegativeTTL)
	assert.Equal(t, bootstrap.DefaultSegmentMaxEntries, *got.LRU.MaxEntries)
	assert.Equal(t, bootstrap.DefaultSegmentShards, *got.LRU.Shards)
	assert.False(t, got.LRU.Off)
	assert.Equal(t, bootstrap.Duration(bootstrap.DefaultSegmentBreakerCooldown), *res.Default.BreakerCooldown)
	assert.Equal(t, bootstrap.DefaultSegmentBreakerFailures, *res.Default.BreakerFailures)
	assert.False(t, *res.Default.NoBreaker)
	assert.Equal(t, bootstrap.PipeliningAuto, cfg.Connections["v"].Valkey.Pipelining)
}

const ioPath = "connections.v.timeouts.io"

func TestValkeyAtomic(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		setting    string
		wantSet    bool
		wantAtomic bool
	}{
		{name: "unset stays unset (the provider decides)", setting: ""},
		{name: "explicitly on", setting: ", atomic: true", wantSet: true, wantAtomic: true},
		{name: "explicitly off", setting: ", atomic: false", wantSet: true},
		{name: "io timeout at the lower bound", setting: ", timeouts: {io: 1s}"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"h:1\"]" + tt.setting + "}\n"
			cfg, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
			require.NoError(t, err)

			got := cfg.Connections["v"].Valkey.Atomic
			require.Equal(t, tt.wantSet, got != nil)

			if tt.wantSet {
				assert.Equal(t, tt.wantAtomic, *got)
			}
		})
	}
}

func TestRedisTimeoutBounds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		setting string
		wantErr string
	}{
		{name: "all three at the lower bound", setting: "{connect: 1s, read: 1s, write: 1s}"},
		{name: "all three well above", setting: "{connect: 10s, read: 1m, write: 1m}"},
		{name: "none set", setting: "{}"},
		{
			name: "connect below", setting: "{connect: 999ms}",
			wantErr: "connections.v.timeouts.connect (line 3): invalid value: expected a duration of at least 1s",
		},
		{
			name: "read below", setting: "{read: 1ms}",
			wantErr: "connections.v.timeouts.read (line 3): invalid value: expected a duration of at least 1s",
		},
		{
			name: "write below", setting: "{write: 1ms}",
			wantErr: "connections.v.timeouts.write (line 3): invalid value: expected a duration of at least 1s",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := "version: 2\nconnections:\n  v: {type: redis, addresses: [\"h:1\"], timeouts: " + tt.setting + "}\n"
			_, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))

			if tt.wantErr == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, bootstrap.ErrInvalidValue)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

func TestRedisAtomicAndScript(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		setting    string
		wantSet    bool
		wantAtomic bool
		wantScript bool
	}{
		{name: "unset stays unset (the provider decides)", setting: ""},
		{name: "explicitly on", setting: ", atomic: true", wantSet: true, wantAtomic: true},
		{name: "explicitly off", setting: ", atomic: false", wantSet: true},
		{name: "the script form", setting: ", script: true", wantScript: true},
		{
			name:       "atomic off and the script form are both kept as written",
			setting:    ", atomic: false, script: true",
			wantSet:    true,
			wantScript: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := "version: 2\nconnections:\n  r: {type: redis, addresses: [\"h:1\"]" + tt.setting + "}\n"
			cfg, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
			require.NoError(t, err)

			got := cfg.Connections["r"].Redis.Atomic
			require.Equal(t, tt.wantSet, got != nil)

			if tt.wantSet {
				assert.Equal(t, tt.wantAtomic, *got)
			}

			assert.Equal(t, tt.wantScript, cfg.Connections["r"].Redis.Script)
		})
	}
}

func TestNoSegmentsSection(t *testing.T) {
	t.Parallel()

	cfg, err := bootstrap.Parse([]byte(control), nil, options(nil, nil, false))
	require.NoError(t, err)
	assert.Nil(t, cfg.Segments)

	var out bytes.Buffer
	require.NoError(t, cfg.Print(&out))
	assert.NotContains(t, out.String(), "segments")
}

// The defaults of the file are the ones of the resolver and of the providers.
func TestDefaultsMatchTheModules(t *testing.T) {
	t.Parallel()

	assert.Equal(t, bootstrap.DefaultSegmentTTL, resolver.DefaultTTL)
	assert.Equal(t, bootstrap.DefaultSegmentNegativeTTL, resolver.DefaultNegativeTTL)
	assert.Equal(t, bootstrap.DefaultSegmentMaxEntries, resolver.DefaultMaxEntries)
	assert.Equal(t, bootstrap.DefaultSegmentShards, resolver.DefaultShards)
	assert.Equal(t, bootstrap.DefaultSegmentBreakerFailures, resolver.DefaultBreakerFailures)
	assert.Equal(t, bootstrap.DefaultSegmentBreakerCooldown, resolver.DefaultBreakerCooldown)
	assert.Equal(t, bootstrap.DefaultSegmentCallTimeout, resolver.DefaultCallTimeout)
	assert.Equal(t, bootstrap.DefaultSegmentMaxOverdue, resolver.DefaultMaxOverdue)
	assert.Equal(t, bootstrap.DefaultSegmentMaxIDBytes, resolver.DefaultMaxIDBytes)
	assert.Equal(t, bootstrap.DefaultSegmentShutdownGrace, resolver.DefaultShutdownGrace)
	assert.Equal(t, bootstrap.DefaultLookupTimeout, redissegment.DefaultTimeout)
	assert.Equal(t, bootstrap.DefaultLookupTimeout, valkeysegment.DefaultTimeout)
	assert.Equal(t, bootstrap.DefaultSegmentKeyPrefix, redissegment.DefaultKeyPrefix)
	assert.Equal(t, bootstrap.DefaultSegmentKeyPrefix, valkeysegment.DefaultKeyPrefix)
	assert.Equal(t, bootstrap.PipeliningAlways, string(valkeysegment.PipeliningAlways))
	assert.Equal(t, bootstrap.PipeliningAuto, string(valkeysegment.PipeliningAuto))
	assert.Equal(t, bootstrap.NormalizeTrimLower, string(resolver.NormalizeTrimLower))
	assert.Equal(t, 100*time.Millisecond, bootstrap.DefaultLookupTimeout)
}

func TestStoreAddressErrors(t *testing.T) {
	t.Parallel()

	runParseErrors(t, []parseErrorCase{
		{
			name:    "white space in the host",
			doc:     "version: 2\nconnections:\n  v: {type: redis, addresses: [\"redis :6379\"]}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: addressPath, wantLine: 3,
		},
		{
			name:    "trailing white space",
			doc:     "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"redis:6379 \"]}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: addressPath, wantLine: 3,
		},
		{
			name:    "empty host",
			doc:     "version: 2\nconnections:\n  v: {type: redis, addresses: [\":6379\"]}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: addressPath, wantLine: 3,
		},
	})
}

func TestStoreAddressesAccepted(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		address       string
		wantAddresses []string
	}{
		{name: "host", address: "redis:6379", wantAddresses: []string{"redis:6379"}},
		{name: "bracketed IPv6", address: "[::1]:6379", wantAddresses: []string{"[::1]:6379"}},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			doc := "version: 2\nconnections:\n  v: {type: redis, addresses: [\"" + tcase.address + "\"]}\n"

			cfg, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
			require.NoError(t, err)
			assert.Equal(t, tcase.wantAddresses, cfg.Connections["v"].Redis.Addresses)
		})
	}
}

// segments.waitForStores is on unless the file turns it off, with or without a segments section.
func TestWaitForStores(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		doc  string
		want bool
	}{
		{name: "no segments section", doc: control, want: true},
		{name: "empty segments section", doc: segmentsHead + "segments: {}\n", want: true},
		{name: "on", doc: segmentsHead + "segments: {waitForStores: true}\n", want: true},
		{name: "off", doc: segmentsHead + "segments: {waitForStores: false}\n", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, options(nil, nil, false))
			require.NoError(t, err)
			assert.Equal(t, tt.want, cfg.EffectiveWaitForStores())

			var out bytes.Buffer
			require.NoError(t, cfg.Print(&out))

			if cfg.Segments != nil {
				assert.Contains(t, out.String(), "waitForStores: "+strconv.FormatBool(tt.want))
			}
		})
	}
}

// The series by segment name are opt-in and capped: off and 100 names by default, a cap below 1 is refused.
func TestMetricsSegmentLabels(t *testing.T) {
	t.Parallel()

	const base = "version: 2\nconnections:\n  c: {type: file, path: /x}\nflagSets:\n  sources: [{connection: c}]\n"

	tests := []struct {
		name           string
		doc            string
		wantErr        string
		wantPerSegment bool
		wantMax        int32
	}{
		{name: "default", doc: base},
		{
			name:           "on with a cap",
			doc:            base + "observability:\n  metrics: {perSegmentLabels: true, maxSegmentLabels: 20}\n",
			wantPerSegment: true,
			wantMax:        20,
		},
		{
			name:    "a cap without the series",
			doc:     base + "observability:\n  metrics: {maxSegmentLabels: 20}\n",
			wantErr: "maxSegmentLabels (line 7): invalid value: needs observability.metrics.perSegmentLabels: true",
		},
		{
			name: "a negative cap", doc: base + "observability:\n  metrics: {maxSegmentLabels: -1}\n",
			wantErr: "observability.metrics.maxSegmentLabels (line 7): invalid value: expected at least 1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, options(nil, nil, false))
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantPerSegment, cfg.Observability.Metrics.PerSegmentLabels)
			assert.Equal(t, tt.wantMax, cfg.Observability.Metrics.MaxSegmentLabels)
		})
	}
}

func TestConfig_EffectiveResolver(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		doc           string
		wantNormalize string
		wantMaxID     int
	}{
		{
			name: "no segments section: the defaults of the relay", doc: "version: 2\n",
			wantNormalize: bootstrap.NormalizeNone, wantMaxID: bootstrap.DefaultSegmentMaxIDBytes,
		},
		{
			name:          "a segments section without the settings",
			doc:           "version: 2\nsegments:\n  resolver: {}\n",
			wantNormalize: bootstrap.NormalizeNone, wantMaxID: bootstrap.DefaultSegmentMaxIDBytes,
		},
		{
			name:          "the settings of the file",
			doc:           "version: 2\nsegments:\n  resolver:\n    maxIdBytes: 40\n    default: {normalize: trimLower}\n",
			wantNormalize: bootstrap.NormalizeTrimLower,
			wantMaxID:     40,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, bootstrap.LoadOptions{})
			require.NoError(t, err)

			got := cfg.EffectiveResolver()
			assert.Equal(t, tt.wantNormalize, got.Default.Normalize)
			require.NotNil(t, got.MaxIDBytes)
			assert.Equal(t, tt.wantMaxID, *got.MaxIDBytes)
		})
	}
}

func TestSegmentsLRU(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		lru          string
		wantOff      bool
		wantTTL      time.Duration
		wantNegative time.Duration
		wantEntries  int
		wantShards   int
	}{
		{
			name: "left out", lru: "lru: {}", wantTTL: bootstrap.DefaultSegmentTTL,
			wantNegative: bootstrap.DefaultSegmentNegativeTTL, wantEntries: bootstrap.DefaultSegmentMaxEntries,
			wantShards: bootstrap.DefaultSegmentShards,
		},
		{name: "lru off", lru: "lru: off", wantOff: true},
		{name: "lru quoted off", lru: "lru: \"off\"", wantOff: true},
		{name: "lru false", lru: "lru: false", wantOff: true},
		{
			name: "lru on", lru: "lru: on", wantTTL: bootstrap.DefaultSegmentTTL,
			wantNegative: bootstrap.DefaultSegmentNegativeTTL, wantEntries: bootstrap.DefaultSegmentMaxEntries,
			wantShards: bootstrap.DefaultSegmentShards,
		},
		{
			name: "lru true", lru: "lru: true", wantTTL: bootstrap.DefaultSegmentTTL,
			wantNegative: bootstrap.DefaultSegmentNegativeTTL, wantEntries: bootstrap.DefaultSegmentMaxEntries,
			wantShards: bootstrap.DefaultSegmentShards,
		},
		{
			name: "every key", lru: "lru: {ttl: 1m, negativeTtl: 2s, maxEntries: 50, shards: 2}",
			wantTTL: time.Minute, wantNegative: 2 * time.Second, wantEntries: 50, wantShards: 2,
		},
		{
			name: "some keys", lru: "lru: {maxEntries: 50}", wantTTL: bootstrap.DefaultSegmentTTL,
			wantNegative: bootstrap.DefaultSegmentNegativeTTL, wantEntries: 50,
			wantShards: bootstrap.DefaultSegmentShards,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := segmentsHead + "segments:\n  " + tt.lru + "\n"
			cfg, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
			require.NoError(t, err)

			got := cfg.EffectiveLRU()
			assert.Equal(t, tt.wantOff, got.Off)

			if tt.wantOff {
				assert.Nil(t, got.TTL, "an off cache has no settings")

				return
			}

			assert.Equal(t, bootstrap.Duration(tt.wantTTL), *got.TTL)
			assert.Equal(t, bootstrap.Duration(tt.wantNegative), *got.NegativeTTL)
			assert.Equal(t, tt.wantEntries, *got.MaxEntries)
			assert.Equal(t, tt.wantShards, *got.Shards)
		})
	}
}

func TestSegmentsLRU_Marshal(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		lru      bootstrap.SegmentsLRU
		wantYAML string
		wantJSON string
	}{
		{name: "lru off", lru: bootstrap.SegmentsLRU{Off: true}, wantYAML: "off\n", wantJSON: `"off"`},
		{
			name: "settings", lru: bootstrap.SegmentsLRU{Shards: new(4)},
			wantYAML: "shards: 4\n", wantJSON: `{"shards":4}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			gotYAML, err := yaml.Marshal(tt.lru)
			require.NoError(t, err)
			assert.YAMLEq(t, tt.wantYAML, string(gotYAML))

			gotJSON, err := jsonv2.Marshal(tt.lru, jsonkit.Wire())
			require.NoError(t, err)
			assert.JSONEq(t, tt.wantJSON, string(gotJSON))
		})
	}
}
