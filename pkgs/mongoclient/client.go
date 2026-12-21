package mongoclient

import (
	"fmt"
	"maps"
	"slices"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/pkgs/optyaml"
)

const (
	maxPoolLimit          = 256
	maxConnectingLimit    = 64
	maxIdleDuration       = 24 * time.Hour
	minHeartbeat          = time.Second
	maxHeartbeat          = time.Hour
	minConnect            = time.Second
	maxConnect            = time.Minute
	defaultMaxPool        = 100
	defaultMaxConnecting  = 2
	defaultConnectTimeout = 30 * time.Second
	defaultHeartbeat      = 10 * time.Second
)

// ClientSettings are the keys of the client section of a mongodb connection: the plain pool, heartbeat, timeout and
// compression options of the MongoDB driver that are safe for a connection whose host, credentials, TLS and read
// preference belong to the typed settings. The section is decoded into this struct, not into [options.ClientOptions],
// so no key reaches the hosts, credentials, TLS, read preference or hooks.
type ClientSettings struct {
	// Compressors lists the wire compressors to negotiate with the server ("snappy", "zlib", "zstd").
	Compressors []string
	// MaxPoolSize bounds the connections in one server pool; MinPoolSize keeps at least that many open.
	MaxPoolSize uint64
	MinPoolSize uint64
	// MaxConnecting bounds how many connections a pool opens at once.
	MaxConnecting uint64
	// MaxConnIdleTime closes a pooled connection that stayed idle that long (0 keeps it until the pool closes).
	MaxConnIdleTime time.Duration
	// ConnectTimeout bounds the dial and handshake of one connection.
	ConnectTimeout time.Duration
	// HeartbeatInterval is the pause between background server checks.
	HeartbeatInterval time.Duration
}

// ClientPolicy gives every numeric field of [ClientSettings] its range. A test walks the struct and fails for a
// numeric field without one.
func ClientPolicy() optyaml.Policy {
	return optyaml.Policy{
		Bounds: map[string]optyaml.Range{
			"MaxPoolSize":       {Min: 1, Max: maxPoolLimit},
			"MinPoolSize":       {Min: 0, Max: maxPoolLimit},
			"MaxConnecting":     {Min: 1, Max: maxConnectingLimit},
			"MaxConnIdleTime":   {Min: 0, Max: int64(maxIdleDuration)},
			"ConnectTimeout":    {Min: int64(minConnect), Max: int64(maxConnect)},
			"HeartbeatInterval": {Min: int64(minHeartbeat), Max: int64(maxHeartbeat)},
		},
	}
}

// ApplyClient sets the pool, timeouts and compressors of opts from the client section, all or nothing: keys that the
// section does not name keep what the URI or driver default gave them. Errors name the path of the key and never a
// value.
func ApplyClient(opts *options.ClientOptions, raw map[string]any) error {
	return applySettings(opts, raw, true)
}

func applySettings(opts *options.ClientOptions, raw map[string]any, hasURI bool) error {
	if len(raw) == 0 {
		return nil
	}

	settings := ClientSettings{
		Compressors:       slices.Clone(opts.Compressors),
		MaxPoolSize:       uint64Or(opts.MaxPoolSize, defaultMaxPool),
		MinPoolSize:       uint64Or(opts.MinPoolSize, 0),
		MaxConnecting:     uint64Or(opts.MaxConnecting, defaultMaxConnecting),
		MaxConnIdleTime:   durationOr(opts.MaxConnIdleTime, 0),
		ConnectTimeout:    durationOr(opts.ConnectTimeout, defaultConnectTimeout),
		HeartbeatInterval: durationOr(opts.HeartbeatInterval, defaultHeartbeat),
	}

	err := optyaml.Decode(&settings, raw, ClientPolicy())
	if err != nil {
		return fmt.Errorf("decode mongo client settings: %w", err)
	}

	hasMax := hasAnyKey(raw, "MaxPoolSize", "maxPoolSize")

	err = checkClient(&settings, hasURI || hasMax)
	if err != nil {
		return err
	}

	if hasMax {
		opts.SetMaxPoolSize(settings.MaxPoolSize)
	}

	if hasAnyKey(raw, "MinPoolSize", "minPoolSize") {
		opts.SetMinPoolSize(settings.MinPoolSize)
	}

	if hasAnyKey(raw, "MaxConnecting", "maxConnecting") {
		opts.SetMaxConnecting(settings.MaxConnecting)
	}

	if hasAnyKey(raw, "MaxConnIdleTime", "maxConnIdleTime") {
		opts.SetMaxConnIdleTime(settings.MaxConnIdleTime)
	}

	if hasAnyKey(raw, "ConnectTimeout", "connectTimeout") {
		opts.SetConnectTimeout(settings.ConnectTimeout)
	}

	if hasAnyKey(raw, "HeartbeatInterval", "heartbeatInterval") {
		opts.SetHeartbeatInterval(settings.HeartbeatInterval)
	}

	if hasAnyKey(raw, "Compressors", "compressors") {
		opts.SetCompressors(slices.Clone(settings.Compressors))
	}

	return nil
}

// CheckSettings checks a client section with no URI, secret or connection, for pre-flight validation.
func CheckSettings(raw map[string]any) error {
	return applySettings(options.Client(), raw, false)
}

func checkClient(settings *ClientSettings, checkPoolBounds bool) error {
	// maxPoolSize=0 in a URI means unlimited connections in driver v2.10.1 (explicit client.maxPoolSize: 0 is
	// already refused by ClientPolicy). Without a URI, only enforce minPoolSize <= maxPoolSize when maxPoolSize is set.
	if checkPoolBounds && settings.MaxPoolSize > 0 && settings.MinPoolSize > settings.MaxPoolSize {
		return fmt.Errorf("client.minPoolSize: %w: expected at most maxPoolSize", optyaml.ErrSetting)
	}

	if len(settings.Compressors) == 0 {
		return nil
	}

	seen := make(map[string]struct{}, len(settings.Compressors))
	for i, comp := range settings.Compressors {
		switch comp {
		case "snappy", "zlib", "zstd":
		default:
			return fmt.Errorf("client.compressors[%d]: %w: expected one of snappy, zlib, zstd", i, optyaml.ErrSetting)
		}

		if _, dup := seen[comp]; dup {
			return fmt.Errorf("client.compressors[%d]: %w: duplicate compressor", i, optyaml.ErrSetting)
		}

		seen[comp] = struct{}{}
	}

	return nil
}

func hasAnyKey(raw map[string]any, names ...string) bool {
	for k := range maps.Keys(raw) {
		if slices.Contains(names, k) {
			return true
		}
	}

	return false
}

func uint64Or(p *uint64, fallback uint64) uint64 {
	if p == nil {
		return fallback
	}

	return *p
}

func durationOr(p *time.Duration, fallback time.Duration) time.Duration {
	if p == nil {
		return fallback
	}

	return *p
}
