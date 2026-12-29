package bootstrap_test

import (
	"bytes"
	"encoding/json/v2"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/weborigin"
)

const settingsBase = "version: 2\nconnections:\n  c: {type: file, path: /x}\nflagSets:\n  sources: [{connection: c}]\n"

// defaultWindow is the reconnect window of a file that sets none.
const defaultWindow = "1s-15s"

// evaluationBodyRefused is the error of an evaluation body limit that is zero, negative or over the bound.
const evaluationBodyRefused = "server.evaluation.maxBodySize (line 7): " +
	"invalid value: expected a size from one byte up to 16MiB"

const opsListeners = "server:\n  listeners:\n    - {name: api, address: \":1031\"}\n" +
	"    - {name: ops, address: \":1032\", role: ops}\n"

// A cache directory flag that is given empty means "no cache directory" and wins over the variable and the file; a
// flag that is not given leaves them in charge.
const fromEnvDir = "/from-env"

const enrichmentPath = "evaluation.contextEnrichment"

const (
	accelPlane = "version: 2\nconnections:\n" +
		"  s3c: {type: s3, region: r, bucket: b}\n" +
		"  events: {type: sqs, region: r, queueUrl: \"https://sqs.r.amazonaws.com/1/flagset-events\"}\n" +
		"  noqueue: {type: sqs, region: r}\n  disk: {type: file, path: /srv/control}\n"
	acceleratorPath = "flagSets.eventAccelerator"
)

// serverSettingsRow is one row of the tables of TestServerSettings and TestServerSettings_Streams.
type serverSettingsRow struct {
	wantEvents     *bootstrap.EventLimit
	wantInFlight   *bootstrap.ByteSize
	name           string
	doc            string
	wantErr        string
	wantStreamURL  string
	wantWindow     string
	wantSwaggerURL string
	wantDelay      int
	wantJSON       int64
	wantYAML       int64
	wantTOML       int64
	wantCollector  int64
	wantEvaluation int64
	wantMax        int
	wantPprof      bool
	wantHide       bool
	wantSSE        bool
	wantWebsocket  bool
	wantSwagger    bool
}

// The settings that returned with the relay: the file is strict, the errors name the path, and the defaults are the
// ones of version 1.
func TestServerSettings(t *testing.T) {
	t.Parallel()

	runServerSettings(t, []serverSettingsRow{
		{
			name: "everything set", wantPprof: true, wantHide: true,
			doc: settingsBase + opsListeners +
				"  hideBanner: true\n  ops: {pprof: {enabled: true}}\n" +
				"  streams: {sse: {enabled: true, publicUrl: \"https://flags.example.com/base\", inactivityDelaySec: 30}}\n" +
				"  validateFlags: {maxJsonBodySize: 2MiB, maxYamlBodySize: 100KiB, maxTomlBodySize: 1500B}\n",
			wantStreamURL: "https://flags.example.com/base", wantDelay: 30,
			wantMax: bootstrap.DefaultMaxStreams, wantWindow: defaultWindow,
			wantJSON: 2 << 20, wantYAML: 100 << 10, wantTOML: 1500,
		},
		{
			name:          "the collector body limit is read",
			doc:           settingsBase + "server:\n  collector: {maxBodySize: 32MiB}\n",
			wantCollector: 32 << 20,
			wantMax:       bootstrap.DefaultMaxStreams, wantWindow: defaultWindow,
		},
		{
			name:         "the collector limit in flight is read",
			doc:          settingsBase + "server:\n  collector: {maxInFlightSize: 64MiB}\n",
			wantInFlight: new(bootstrap.ByteSize(64 << 20)),
			wantMax:      bootstrap.DefaultMaxStreams, wantWindow: defaultWindow,
		},
		{
			name: "the collector event limit is read",
			doc:  settingsBase + "server:\n  collector: {maxEvents: 5000}\n",
			wantEvents: new(
				bootstrap.EventLimit(5000),
			),
			wantMax:    bootstrap.DefaultMaxStreams,
			wantWindow: defaultWindow,
		},
		{
			name:       "a collector event limit of zero is the default of the endpoint",
			wantEvents: new(bootstrap.EventLimit(0)),
			doc:        settingsBase + "server:\n  collector: {maxEvents: 0}\n",
			wantMax:    bootstrap.DefaultMaxStreams,
			wantWindow: defaultWindow,
		},
		{
			name:    "a negative collector event limit",
			doc:     settingsBase + "server:\n  collector: {maxEvents: -1}\n",
			wantErr: "server.collector.maxEvents (line 7): invalid value: expected zero (the default) or more",
		},
		{
			name:    "a flag source check interval under a second",
			doc:     settingsBase + "server:\n  configSync: {minInterval: 500ms}\n",
			wantErr: "server.configSync.minInterval (line 7): invalid value: expected at least 1s",
		},
		{
			name: "a flag source check interval over the wait of a request",
			doc: "version: 2\nconnections:\n  c: {type: file, path: /x}\n" +
				"flagSets:\n  pollInterval: 1m\n  sources: [{connection: c}]\n" +
				"server:\n  configSync: {minInterval: 5s}\n",
			wantErr: "server.configSync.minInterval (line 8): invalid value: expected at most 2s, " +
				"the longest a request waits for a check",
		},
		{
			name: "a flag source check interval over the poll interval",
			doc: "version: 2\nconnections:\n  c: {type: file, path: /x}\n" +
				"flagSets:\n  pollInterval: 1m\n  sources: [{connection: c}]\n" +
				"server:\n  configSync: {minInterval: 2m}\n",
			wantErr: "server.configSync.minInterval",
		},
		{
			name: "a flag source check interval over the default poll interval of a relay with the plain flags section",
			doc: "version: 2\nconnections:\n  c: {type: file, path: /x}\n" +
				"flags:\n  sources:\n    - {connection: c, key: a.yaml}\n" +
				"server:\n  configSync: {minInterval: 2m}\n",
			wantErr: "server.configSync.minInterval",
		},
		{
			name:    "a collector event limit that is not a number",
			doc:     settingsBase + "server:\n  collector: {maxEvents: lots}\n",
			wantErr: "server.collector.maxEvents",
		},
		{
			name:           "the evaluation body limit is read",
			doc:            settingsBase + "server:\n  evaluation: {maxBodySize: 128KiB}\n",
			wantEvaluation: 128 << 10,
			wantMax:        bootstrap.DefaultMaxStreams, wantWindow: defaultWindow,
		},
		{
			name:           "the evaluation body limit at the upper bound is read",
			doc:            settingsBase + "server:\n  evaluation: {maxBodySize: 16MiB}\n",
			wantEvaluation: 16 << 20,
			wantMax:        bootstrap.DefaultMaxStreams, wantWindow: defaultWindow,
		},
		{
			name:    "an evaluation body limit one byte over the upper bound is refused",
			doc:     settingsBase + "server:\n  evaluation: {maxBodySize: 16777217B}\n",
			wantErr: evaluationBodyRefused,
		},
		{
			name:    "an evaluation body limit of 1TiB is refused",
			doc:     settingsBase + "server:\n  evaluation: {maxBodySize: 1TiB}\n",
			wantErr: evaluationBodyRefused,
		},
		{
			name:    "an evaluation body limit of zero is refused",
			doc:     settingsBase + "server:\n  evaluation: {maxBodySize: 0B}\n",
			wantErr: evaluationBodyRefused,
		},
		{
			name:    "a negative evaluation body limit is refused",
			doc:     settingsBase + "server:\n  evaluation: {maxBodySize: -1KiB}\n",
			wantErr: "invalid size",
		},
		{
			name: "a collector body limit of zero is the default of the endpoint", doc: settingsBase +
				"server:\n  collector: {maxBodySize: 0B}\n", wantMax: bootstrap.DefaultMaxStreams, wantWindow: defaultWindow,
		},
		{
			name:    "a collector body limit that is a bare number",
			doc:     settingsBase + "server:\n  collector: {maxBodySize: 100}\n",
			wantErr: "invalid size: write it as a string such as \"64KiB\"",
		},
		{
			name: "a size of zero is the default of the endpoint", doc: settingsBase +
				"server:\n  validateFlags: {maxJsonBodySize: 0B}\n",
			wantMax: bootstrap.DefaultMaxStreams, wantWindow: defaultWindow,
		},
		{
			name: "pprof needs an ops listener",
			doc:  settingsBase + "server:\n  ops: {pprof: {enabled: true}}\n",
			wantErr: "server.ops.pprof.enabled (line 7): invalid value: needs a listener with role ops, " +
				"pprof is never served on the api listener",
		},
		{
			name: "swagger is off by default", doc: settingsBase + opsListeners,
			wantMax: bootstrap.DefaultMaxStreams, wantWindow: defaultWindow,
		},
		{
			name: "swagger with the public URL of the api listener", wantSwagger: true,
			doc: settingsBase + opsListeners +
				"  ops: {swagger: {enabled: true, publicUrl: \"https://flags.example.com\"}}\n",
			wantSwaggerURL: "https://flags.example.com",
			wantMax:        bootstrap.DefaultMaxStreams, wantWindow: defaultWindow,
		},
		{
			name:    "swagger needs an ops listener",
			doc:     settingsBase + "server:\n  ops: {swagger: {enabled: true}}\n",
			wantErr: "server.ops.swagger.enabled (line 7): invalid value: needs a listener with role ops",
		},
		{
			name:    "a swagger public URL needs swagger",
			doc:     settingsBase + "server:\n  ops: {swagger: {publicUrl: \"https://flags.example.com\"}}\n",
			wantErr: "needs server.ops.swagger.enabled: true",
		},
		{
			name:    "an unknown key under ops",
			doc:     settingsBase + "server:\n  ops: {pprof: {enable: true}}\n",
			wantErr: bootstrap.ErrUnknownKey.Error(),
		},
		{
			name:    "a stream URL that is not http",
			doc:     settingsBase + "server:\n  streams: {sse: {enabled: true, publicUrl: \"ftp://flags.example.com\"}}\n",
			wantErr: "server.streams.sse.publicUrl (line 7): invalid value: expected an http or https URL",
		},
		{
			name: "a stream URL with credentials",
			doc: settingsBase + "server:\n  streams: {sse: {enabled: true, publicUrl: \"https://user:" + testsecret.Decode(
				"cHc=",
			) + "@flags.example.com\"}}\n",
			wantErr: "server.streams.sse.publicUrl (line 7): invalid value: credentials in the URL are not allowed",
		},
		{
			name: "a stream URL with a query",
			doc: settingsBase +
				"server:\n  streams: {sse: {enabled: true, publicUrl: \"https://flags.example.com/?a=b\"}}\n",
			wantErr: "a query or a fragment is not allowed",
		},
		{
			name: "a stream URL with the SSE stream off",
			doc:  settingsBase + "server:\n  streams: {sse: {enabled: false, publicUrl: \"https://flags.example.com\"}}\n",
			wantErr: "server.streams.sse.publicUrl (line 7): invalid value: must not be set while " +
				"server.streams.sse.enabled is not true, as the answers would point clients at a stream that is not " +
				"served: set server.streams.sse.enabled: true, or remove publicUrl",
		},
		{
			name:    "a stream URL with enabled left out",
			doc:     settingsBase + "server:\n  streams: {sse: {publicUrl: \"https://flags.example.com\"}}\n",
			wantErr: "set server.streams.sse.enabled: true, or remove publicUrl",
		},
		{
			name:    "a negative inactivity delay",
			doc:     settingsBase + "server:\n  streams: {sse: {inactivityDelaySec: -1}}\n",
			wantErr: "server.streams.sse.inactivityDelaySec (line 7): invalid value: expected zero or more seconds",
		},
		{
			name: "the removed ofrepEventStream key",
			doc:  settingsBase + "server:\n  ofrepEventStream: {baseUrl: \"https://flags.example.com\"}\n",
			wantErr: "server.ofrepEventStream (line 7): unknown key: \"ofrepEventStream\" is removed: write " +
				"server.streams.sse.publicUrl",
		},
		{
			name: "the removed true form of sse",
			doc:  settingsBase + "server:\n  streams: {sse: true}\n",
			wantErr: "server.streams.sse (line 7): invalid YAML: expected a mapping, the true or false form is removed: " +
				"write sse: {enabled: true}",
		},
		{
			name:    "the removed false form of websocket",
			doc:     settingsBase + "server:\n  streams: {websocket: false}\n",
			wantErr: "write websocket: {enabled: true} or {enabled: false}",
		},
		{
			name:    "an unknown key under sse",
			doc:     settingsBase + "server:\n  streams: {sse: {enable: true}}\n",
			wantErr: bootstrap.ErrUnknownKey.Error(),
		},
		{
			name:    "an unknown key under websocket",
			doc:     settingsBase + "server:\n  streams: {websocket: {publicUrl: x}}\n",
			wantErr: bootstrap.ErrUnknownKey.Error(),
		},
		{
			name:    "a size that is a bare number",
			doc:     settingsBase + "server:\n  validateFlags: {maxJsonBodySize: 100}\n",
			wantErr: "invalid size: write it as a string such as \"64KiB\"",
		},
		{
			name:    "a fraction of a byte",
			doc:     settingsBase + "server:\n  validateFlags: {maxJsonBodySize: 0.5B}\n",
			wantErr: "invalid size: expected a size such as \"64KiB\", with a fraction only above the byte",
		},
		{
			name:    "a size below one byte",
			doc:     settingsBase + "server:\n  validateFlags: {maxJsonBodySize: 0.0001KiB}\n",
			wantErr: "invalid size: the size is below one byte",
		},
		{
			name:    "a size that is not a size",
			doc:     settingsBase + "server:\n  validateFlags: {maxTomlBodySize: lots}\n",
			wantErr: "invalid size: expected a size",
		},
	})
}

// The settings of the change streams: the cap, the limits per key and for callers without a key, the allowed origins
// and the reconnect window.
func TestServerSettings_Streams(t *testing.T) {
	t.Parallel()

	runServerSettings(t, []serverSettingsRow{
		{
			name: "defaults stay unset: the endpoint applies 1MiB, 64KiB and 64KiB", doc: settingsBase,
			wantMax: bootstrap.DefaultMaxStreams, wantWindow: defaultWindow,
		},
		{
			name: "each stream object is read", wantMax: bootstrap.DefaultMaxStreams, wantWindow: defaultWindow,
			doc:     settingsBase + "server:\n  streams: {sse: {enabled: true}, websocket: {enabled: true}}\n",
			wantSSE: true, wantWebsocket: true,
		},
		{
			name: "an omitted object is off", wantMax: bootstrap.DefaultMaxStreams, wantWindow: defaultWindow,
			doc: settingsBase + "server:\n  streams: {sse: {enabled: true}}\n", wantSSE: true,
		},
		{
			name: "a stream without enabled is off", wantMax: bootstrap.DefaultMaxStreams,
			wantWindow: defaultWindow, doc: settingsBase + "server:\n  streams: {sse: {}, websocket: {}}\n",
		},
		{
			name: "the change streams: a cap and a reconnect window", wantMax: 500, wantWindow: "2s-30s",
			doc: settingsBase + "server:\n  streams: {maxConnections: 500, reconnectMin: 2s, reconnectMax: 30s}\n",
		},
		{
			name: "a cap of zero turns the cap off", wantMax: 0, wantWindow: defaultWindow,
			doc: settingsBase + "server:\n  streams: {maxConnections: 0}\n",
		},
		{
			name:       "a window of zero turns the reconnect hint off",
			wantMax:    bootstrap.DefaultMaxStreams,
			wantWindow: "1s-0s",
			doc:        settingsBase + "server:\n  streams: {reconnectMax: 0s}\n",
		},
		{
			name:    "a negative cap",
			doc:     settingsBase + "server:\n  streams: {sse: {enabled: true}, maxConnections: -1}\n",
			wantErr: "server.streams.maxConnections (line 7): invalid value: expected zero (no cap) or more",
		},
		{
			name:    "a negative limit per key",
			doc:     settingsBase + "server:\n  streams: {sse: {enabled: true}, maxConnectionsPerKey: -1}\n",
			wantErr: "server.streams.maxConnectionsPerKey (line 7): invalid value: expected zero (no limit) or more",
		},
		{
			name:    "a negative limit for the callers without a key",
			doc:     settingsBase + "server:\n  streams: {sse: {enabled: true}, maxAnonymousConnections: -1}\n",
			wantErr: "server.streams.maxAnonymousConnections (line 7): invalid value: expected zero (no limit) or more",
		},
		{
			name:       "the limits per key and anonymous, and the allowed origins, are read",
			wantSSE:    true,
			wantMax:    500,
			wantWindow: defaultWindow,
			doc: settingsBase + "server:\n  streams: {sse: {enabled: true}, maxConnections: 500, maxConnectionsPerKey: 100, " +
				"maxAnonymousConnections: 0, allowedOrigins: [\"https://app.example\"]}\n",
		},
		{
			name:    "a reconnect window above ten minutes",
			doc:     settingsBase + "server:\n  streams: {sse: {enabled: true}, reconnectMax: 11m}\n",
			wantErr: "server.streams.reconnectMax (line 7): invalid value: expected at most 10m0s",
		},
		{
			name:    "a lower end above the upper end",
			doc:     settingsBase + "server:\n  streams: {sse: {enabled: true}, reconnectMin: 20s, reconnectMax: 5s}\n",
			wantErr: "server.streams.reconnectMin (line 7): invalid value: expected at most server.streams.reconnectMax",
		},
		{
			name:    "one stream off and a bad window is still refused",
			doc:     settingsBase + "server:\n  streams: {websocket: {enabled: true}, reconnectMin: 20s, reconnectMax: 5s}\n",
			wantErr: "server.streams.reconnectMin (line 7): invalid value: expected at most server.streams.reconnectMax",
		},
		{
			name:       "both streams off: the other settings have no effect and are not refused",
			wantMax:    bootstrap.DefaultMaxStreams,
			wantWindow: "20s-5s",
			doc: settingsBase +
				"server:\n  streams: {sse: {enabled: false}, websocket: {enabled: false}, reconnectMin: 20s, reconnectMax: 5s}\n",
		},
		{
			name:    "an unknown key under streams",
			doc:     settingsBase + "server:\n  streams: {maxConnection: 5}\n",
			wantErr: bootstrap.ErrUnknownKey.Error(),
		},
	})
}

// A public URL of the Swagger settings that the content security policy of the page cannot carry is refused.
func TestServerSettings_SwaggerURL(t *testing.T) {
	t.Parallel()

	const swaggerURLErr = "server.ops.swagger.publicUrl (line 10): invalid value: "

	swaggerURL := func(url string) string {
		return settingsBase + opsListeners + "  ops: {swagger: {enabled: true, publicUrl: \"" + url + "\"}}\n"
	}

	runServerSettings(t, []serverSettingsRow{
		{
			name: "a swagger public URL that is not absolute",
			doc: settingsBase + opsListeners +
				"  ops: {swagger: {enabled: true, publicUrl: \"flags.example.com\"}}\n",
			wantErr: "expected an http or https URL",
		},
		{
			name: "a swagger public URL with credentials",
			doc: settingsBase + opsListeners +
				"  ops: {swagger: {enabled: true, publicUrl: \"https://user:" + testsecret.Decode(
				"cHc=",
			) + "@flags.example.com\"}}\n",
			wantErr: swaggerURLErr + weborigin.ErrUserInfo.Error(),
		},
		{
			name:    "a swagger public URL with an IPv6 zone",
			doc:     swaggerURL("http://[::1%25%20https:%20]"),
			wantErr: swaggerURLErr + weborigin.ErrIPv6.Error(),
		},
		{
			name:    "a swagger public URL with an IPv6 address",
			doc:     swaggerURL("http://[::1]:8080"),
			wantErr: swaggerURLErr + weborigin.ErrIPv6.Error(),
		},
		{
			name:    "a swagger public URL with a space",
			doc:     swaggerURL("https://a b.example.com"),
			wantErr: swaggerURLErr + weborigin.ErrURL.Error(),
		},
		{
			name:    "a swagger public URL with an encoded space",
			doc:     swaggerURL("https://a%20b.example.com"),
			wantErr: swaggerURLErr + weborigin.ErrURL.Error(),
		},
		{
			name:    "a swagger public URL with a semicolon",
			doc:     swaggerURL("https://a;b.example.com"),
			wantErr: swaggerURLErr + weborigin.ErrHost.Error(),
		},
		{
			name:    "a swagger public URL with a comma",
			doc:     swaggerURL("https://a,b.example.com"),
			wantErr: swaggerURLErr + weborigin.ErrHost.Error(),
		},
		{
			name:    "a swagger public URL with a quote",
			doc:     swaggerURL("https://a'b.example.com"),
			wantErr: swaggerURLErr + weborigin.ErrHost.Error(),
		},
		{
			name:    "a swagger public URL with a wildcard",
			doc:     swaggerURL("https://*.example.com"),
			wantErr: swaggerURLErr + weborigin.ErrHost.Error(),
		},
		{
			name:    "a swagger public URL with an underscore",
			doc:     swaggerURL("https://my_host"),
			wantErr: swaggerURLErr + weborigin.ErrHost.Error(),
		},
		{
			name:    "a swagger public URL that is not ASCII",
			doc:     swaggerURL("https://bücher.example"),
			wantErr: swaggerURLErr + weborigin.ErrHost.Error(),
		},
		{
			name:    "a swagger public URL with a port only",
			doc:     swaggerURL("http://:8080"),
			wantErr: swaggerURLErr + weborigin.ErrHost.Error(),
		},
		{
			name:    "a swagger public URL with a port out of range",
			doc:     swaggerURL("https://flags.example.com:65536"),
			wantErr: swaggerURLErr + weborigin.ErrPort.Error(),
		},
		{
			name:    "a swagger public URL with a query",
			doc:     swaggerURL("https://flags.example.com?a=b"),
			wantErr: swaggerURLErr + weborigin.ErrQuery.Error(),
		},
	})
}

// runServerSettings parses the document of each row and compares the server settings it gives.
func runServerSettings(t *testing.T, tests []serverSettingsRow) {
	t.Helper()

	for i := range tests {
		tt := &tests[i]

		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, options(nil, nil, false))
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				assert.NotContains(t, err.Error(), "pw@", "a URL with credentials is never in an error")

				return
			}

			require.NoError(t, err)

			assert.Equal(t, tt.wantPprof, cfg.Server.Ops.Pprof.Enabled)
			assert.Equal(t, tt.wantHide, cfg.Server.HideBanner)
			assert.Equal(t, tt.wantSwagger, cfg.Server.Ops.Swagger.Enabled)
			assert.Equal(t, tt.wantSwaggerURL, cfg.Server.Ops.Swagger.PublicURL)
			assert.Equal(t, tt.wantMax, *cfg.Server.Streams.MaxConnections)
			assert.Equal(
				t,
				tt.wantWindow,
				cfg.Server.Streams.ReconnectMin.String()+"-"+cfg.Server.Streams.ReconnectMax.String(),
			)
			assert.Equal(t, tt.wantSSE || tt.wantStreamURL != "", cfg.Server.Streams.SSEOn())
			assert.Equal(t, tt.wantWebsocket, cfg.Server.Streams.WebsocketOn())

			assert.Equal(t, tt.wantStreamURL, cfg.Server.Streams.SSE.PublicURL)
			assert.Equal(t, tt.wantDelay, cfg.Server.Streams.SSE.InactivityDelaySec)
			assert.Equal(t, tt.wantJSON, sizeOf(cfg.Server.ValidateFlags.MaxJSONBodySize))
			assert.Equal(t, tt.wantYAML, sizeOf(cfg.Server.ValidateFlags.MaxYAMLBodySize))
			assert.Equal(t, tt.wantTOML, sizeOf(cfg.Server.ValidateFlags.MaxTOMLBodySize))
			assert.Equal(t, tt.wantCollector, sizeOf(cfg.Server.Collector.MaxBodySize))
			assert.Equal(t, tt.wantEvaluation, sizeOf(cfg.Server.Evaluation.MaxBodySize))
			assert.Equal(t, tt.wantEvents, cfg.Server.Collector.MaxEvents)
			assert.Equal(t, tt.wantInFlight, cfg.Server.Collector.MaxInFlightSize)
		})
	}
}

// The effective print writes the sizes in the form the file reads, and what it prints loads again.
func TestValidateFlagsPrintRoundTrip(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		size      string
		wantPrint string
	}{
		{name: "mebibytes", size: "3MiB", wantPrint: "maxJsonBodySize: 3MiB"},
		{name: "kibibytes", size: "96KiB", wantPrint: "maxJsonBodySize: 96KiB"},
		{name: "bytes", size: "1000B", wantPrint: "maxJsonBodySize: 1000B"},
		{name: "a decimal unit", size: "1MB", wantPrint: "maxJsonBodySize: 1000000B"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := settingsBase + "server:\n  validateFlags: {maxJsonBodySize: " + tt.size + "}\n"

			cfg, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
			require.NoError(t, err)

			var printed bytes.Buffer
			require.NoError(t, cfg.Print(&printed))
			assert.Contains(t, printed.String(), tt.wantPrint)

			again, err := bootstrap.Parse(printed.Bytes(), nil, options(nil, nil, false))
			require.NoError(t, err)
			assert.Equal(t, *cfg.Server.ValidateFlags.MaxJSONBodySize, *again.Server.ValidateFlags.MaxJSONBodySize)
		})
	}
}

// sizeOf is the size in bytes of a limit, 0 when the file does not set it.
func sizeOf(size *bootstrap.ByteSize) int64 {
	if size == nil {
		return 0
	}

	return int64(*size)
}

// The one rule of a host:port address (the port is digits, no sign, no leading zero) holds for the brokers of a Kafka
// exporter and for the OTLP endpoint, and the error names the path of the key.
func TestAddressPortRuleOfBrokersAndOTLPEndpoint(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		doc      string
		wantPath string
	}{
		{name: "a broker", doc: "exporters:\n  e: {kind: kafka, kafka: {topic: t, addresses: [\"h:9092\"]}}\n"},
		{
			name:     "a broker with a leading zero",
			doc:      "exporters:\n  e: {kind: kafka, kafka: {topic: t, addresses: [\"h:09092\"]}}\n",
			wantPath: "exporters.e.kafka.addresses[0]",
		},
		{
			name:     "the second broker with a sign",
			doc:      "exporters:\n  e: {kind: kafka, kafka: {topic: t, addresses: [\"h:9092\", \"h:+9092\"]}}\n",
			wantPath: "exporters.e.kafka.addresses[1]",
		},
		{name: "the OTLP endpoint", doc: "observability:\n  tracing: {otlpEndpoint: \"collector:4317\"}\n"},
		{
			name:     "the OTLP endpoint with a leading zero",
			doc:      "observability:\n  tracing: {otlpEndpoint: \"collector:04317\"}\n",
			wantPath: "observability.tracing.otlpEndpoint",
		},
		{
			name:     "the OTLP endpoint with a sign",
			doc:      "observability:\n  tracing: {otlpEndpoint: \"collector:+4317\"}\n",
			wantPath: "observability.tracing.otlpEndpoint",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := bootstrap.Parse([]byte(settingsBase+tt.doc), nil, options(nil, nil, false))
			if tt.wantPath == "" {
				require.NoError(t, err)

				return
			}

			require.Error(t, err)
			assert.NotNil(t, findError(t, err, bootstrap.ErrInvalidValue, tt.wantPath))
		})
	}
}

func TestCacheDirFlagGivenEmpty(t *testing.T) {
	t.Parallel()

	const fileDoc = "version: 2\nconnections:\n  c: {type: file, path: /x}\nflagSets:\n  sources: [{connection: c}]\n" +
		"cacheDir: /from-file\n"

	tests := []struct {
		env       envMap
		name      string
		flag      string
		wantDir   string
		flagGiven bool
	}{
		{name: "not given, file only", wantDir: "/from-file"},
		{name: "not given, env set", env: envMap{bootstrap.EnvCacheDir: fromEnvDir}, wantDir: fromEnvDir},
		{name: "given empty, file set", flagGiven: true, wantDir: ""},
		{
			name:      "given empty, env and file set",
			flagGiven: true,
			env:       envMap{bootstrap.EnvCacheDir: fromEnvDir},
			wantDir:   "",
		},
		{
			name: "given a value, env and file set", flagGiven: true, flag: "/from-flag",
			env: envMap{bootstrap.EnvCacheDir: fromEnvDir}, wantDir: "/from-flag",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse(
				[]byte(fileDoc),
				&bootstrap.Overrides{CacheDir: tt.flag, CacheDirGiven: tt.flagGiven},
				options(tt.env, nil, false),
			)
			require.NoError(t, err)
			assert.Equal(t, tt.wantDir, cfg.CacheDir)
		})
	}
}

// The old name of the cache directory, stateDir, is not read: it is an unknown key at its place in the file.
func TestStateDirIsAnUnknownKey(t *testing.T) {
	t.Parallel()

	const doc = "version: 2\nconnections:\n  c: {type: file, path: /x}\nflagSets:\n  sources: [{connection: c}]\n" +
		"  stateDir: /old\n"

	_, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
	require.ErrorIs(t, err, bootstrap.ErrUnknownKey)
	assert.Contains(t, err.Error(), "flagSets.stateDir")
}

func enrichmentDoc(body string) string {
	return "version: 2\nevaluation:\n  contextEnrichment:\n" + body
}

// The enrichment is free-form: objects, lists and scalars at any depth are accepted by the loader and the schema, while
// the rest of the file stays strict.
func TestContextEnrichmentIsFreeForm(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile("../../../.schema/bootstrap-schema.json")
	require.NoError(t, err)

	checker, root, err := newSchemaChecker(raw)
	require.NoError(t, err)

	tests := []struct {
		want map[string]any
		name string
		doc  string
	}{
		{
			name: "scalars", doc: enrichmentDoc("    region: eu\n    tier: 3\n    beta: true\n    ratio: 1.5\n"),
			want: map[string]any{"region": "eu", "tier": 3, "beta": true, "ratio": 1.5},
		},
		{
			name: "object and list", doc: enrichmentDoc("    company: {size: 120}\n    labels: [beta, pro]\n"),
			want: map[string]any{"company": map[string]any{"size": 120}, "labels": []any{"beta", "pro"}},
		},
		{
			name: "nested list of objects",
			doc:  enrichmentDoc("    teams:\n      - {name: a, tags: [x]}\n      - {name: b}\n"),
			want: map[string]any{"teams": []any{
				map[string]any{"name": "a", "tags": []any{"x"}}, map[string]any{"name": "b"},
			}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			loaded, schemaOK := verdicts(t, checker, root, tt.doc)
			assert.True(t, loaded, "the loader accepts it")
			assert.True(t, schemaOK, "the schema accepts it")

			cfg, parseErr := bootstrap.Parse([]byte(tt.doc), nil, options(nil, nil, false))
			require.NoError(t, parseErr)
			assert.Equal(t, tt.want, cfg.Evaluation.ContextEnrichment)

			_, jsonErr := json.Marshal(cfg.Evaluation.ContextEnrichment, jsonkit.Wire())
			require.NoError(t, jsonErr, "what the loader accepts is encodable as JSON")
		})
	}
}

func TestContextEnrichmentRejections(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr  error
		name     string
		doc      string
		wantPath string
	}{
		{
			name: "duplicate key at depth", doc: enrichmentDoc("    a:\n      b: 1\n      b: 2\n"),
			wantPath: enrichmentPath + ".a.b", wantErr: bootstrap.ErrDuplicateName,
		},
		{
			name: "unknown key elsewhere stays an error", doc: "version: 2\nevaluation:\n  bogus: 1\n",
			wantPath: "evaluation.bogus", wantErr: bootstrap.ErrUnknownKey,
		},
		{
			name:     "infinity",
			doc:      enrichmentDoc("    a: .inf\n"),
			wantPath: enrichmentPath + ".a",
			wantErr:  bootstrap.ErrInvalidValue,
		},
		{
			name: "minus infinity at depth", doc: enrichmentDoc("    a:\n      b: [1, -.inf]\n"),
			wantPath: enrichmentPath + ".a.b[1]", wantErr: bootstrap.ErrInvalidValue,
		},
		{
			name: "not a number", doc: enrichmentDoc("    a: {b: .nan}\n"), wantPath: enrichmentPath + ".a.b",
			wantErr: bootstrap.ErrInvalidValue,
		},
		{
			name: "a timestamp", doc: enrichmentDoc("    since: 2001-12-14\n"), wantPath: enrichmentPath + ".since",
			wantErr: bootstrap.ErrInvalidValue,
		},
		{
			name: "binary", doc: enrichmentDoc("    blob: !!binary aGVsbG8=\n"), wantPath: enrichmentPath + ".blob",
			wantErr: bootstrap.ErrInvalidValue,
		},
		{
			name: "non string key", doc: enrichmentDoc("    a:\n      1: x\n"),
			wantPath: enrichmentPath + ".a.1", wantErr: bootstrap.ErrInvalidValue,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := bootstrap.Parse([]byte(tt.doc), nil, options(nil, nil, false))
			require.Error(t, err)
			assert.NotNil(t, findError(t, err, tt.wantErr, tt.wantPath))
		})
	}
}

func accelDoc(conn, accelerator string) string {
	return accelPlane + "flagSets:\n  sources:\n    - {connection: " + conn + "}\n" + accelerator
}

func TestParse_EventAccelerator(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		doc          string
		wantErr      error
		wantPath     string
		wantOn       bool
		wantInterval time.Duration
	}{
		{name: "absent: off", doc: accelDoc("s3c", "")},
		{
			name:   "a queue connection turns it on with the default window",
			wantOn: true,
			doc: accelDoc(
				"s3c",
				"  eventAccelerator: {connection: events}\n",
			),
			wantInterval: bootstrap.DefaultAcceleratorInterval,
		},
		{
			name: "an interval", wantOn: true, wantInterval: 30 * time.Second,
			doc: accelDoc("s3c", "  eventAccelerator: {connection: events, minInterval: 30s}\n"),
		},
		{
			name: "the shortest interval", wantOn: true, wantInterval: time.Second,
			doc: accelDoc("s3c", "  eventAccelerator: {connection: events, minInterval: 1s}\n"),
		},
		{
			name:     "an interval below one second",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: acceleratorPath + ".minInterval",
			doc:      accelDoc("s3c", "  eventAccelerator: {connection: events, minInterval: 500ms}\n"),
		},
		{
			name:     "an interval above one hour",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: acceleratorPath + ".minInterval",
			doc:      accelDoc("s3c", "  eventAccelerator: {connection: events, minInterval: 2h}\n"),
		},
		{
			name: "no connection", wantErr: bootstrap.ErrMissingValue, wantPath: acceleratorPath + ".connection",
			doc: accelDoc("s3c", "  eventAccelerator: {minInterval: 5s}\n"),
		},
		{
			name:     "a connection that is not defined",
			wantErr:  bootstrap.ErrDanglingReference,
			wantPath: acceleratorPath + ".connection",
			doc:      accelDoc("s3c", "  eventAccelerator: {connection: nowhere}\n"),
		},
		{
			name: "a connection that is not a queue", wantErr: bootstrap.ErrWrongConnectionType,
			wantPath: acceleratorPath + ".connection", doc: accelDoc("s3c", "  eventAccelerator: {connection: s3c}\n"),
		},
		{
			name:     "a queue connection without a queue URL",
			wantErr:  bootstrap.ErrMissingValue,
			wantPath: acceleratorPath + ".connection",
			doc:      accelDoc("s3c", "  eventAccelerator: {connection: noqueue}\n"),
		},
		{
			name:     "a source that is not an s3 bucket",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: acceleratorPath,
			doc:      accelDoc("disk", "  eventAccelerator: {connection: events}\n"),
		},
		{
			name: "an unknown key", wantErr: bootstrap.ErrUnknownKey,
			doc: accelDoc("s3c", "  eventAccelerator: {connection: events, queueUrl: x}\n"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, options(nil, nil, false))
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				require.ErrorContains(t, err, tt.wantPath)

				return
			}

			require.NoError(t, err)

			accelerator := cfg.FlagSets.EventAccelerator
			assert.Equal(t, tt.wantOn, accelerator != nil)

			if tt.wantOn {
				assert.Equal(t, tt.wantInterval, time.Duration(*accelerator.MinInterval))
				assert.Equal(t, "events", accelerator.Connection)
			}
		})
	}
}

// The shutdown settings: the file, then the variable over it; a value that is not a positive duration, or is above
// the bound, is refused with its source.
func TestShutdownSettings(t *testing.T) {
	t.Parallel()

	const base = "version: 2\nconnections:\n  c: {type: file, path: /x}\nflagSets:\n  sources: [{connection: c}]\n"

	tests := []struct {
		env             envMap
		name            string
		doc             string
		wantErr         string
		wantDrainDelay  time.Duration
		wantTimeout     time.Duration
		wantDrainDelayN bool
		wantTimeoutN    bool
	}{
		{
			name:            "unset",
			doc:             base,
			wantDrainDelayN: true,
			wantTimeoutN:    true,
			wantTimeout:     bootstrap.DefaultShutdownTimeout,
		},
		{
			name:            "explicit zero drain delay",
			doc:             base + "server:\n  shutdown: {drainDelay: 0s}\n",
			wantDrainDelayN: true,
			wantTimeoutN:    true,
			wantTimeout:     bootstrap.DefaultShutdownTimeout,
		},
		{
			name:            "a zero drain delay from a variable",
			doc:             base,
			env:             envMap{bootstrap.EnvShutdownDrainDelay: "0s"},
			wantDrainDelayN: true,
			wantTimeoutN:    true,
			wantTimeout:     bootstrap.DefaultShutdownTimeout,
		},
		{name: "a zero timeout", doc: base + "server:\n  shutdown: {timeout: 0s}\n", wantErr: "invalid duration"},
		{
			name:            "from the file",
			wantDrainDelayN: true,
			wantDrainDelay:  20 * time.Second,
			wantTimeout:     time.Minute,
			wantTimeoutN:    true,
			doc:             base + "server:\n  shutdown: {drainDelay: 20s, timeout: 1m}\n",
		},
		{
			name: "variables win over the file", wantDrainDelayN: true, wantDrainDelay: 5 * time.Second,
			wantTimeout: 30 * time.Second, wantTimeoutN: true,
			doc: base + "server:\n  shutdown: {drainDelay: 20s, timeout: 1m}\n",
			env: envMap{
				bootstrap.EnvShutdownDrainDelay: "5s", bootstrap.EnvShutdownTimeout: "30s",
			},
		},
		{
			name:    "a variable that is not a duration",
			doc:     base,
			env:     envMap{bootstrap.EnvShutdownTimeout: "soon"},
			wantErr: "server.shutdown.timeout: invalid duration: set by environment variable SEMAPHORE_SHUTDOWN_TIMEOUT",
		},
		{
			name: "a zero timeout variable", doc: base, env: envMap{bootstrap.EnvShutdownTimeout: "0s"},
			wantErr: "server.shutdown.timeout: invalid duration: set by environment variable " +
				"SEMAPHORE_SHUTDOWN_TIMEOUT",
		},
		{
			name: "a drain delay above the bound", doc: base + "server:\n  shutdown: {drainDelay: 11m}\n",
			wantErr: "server.shutdown.drainDelay (line 7): invalid value: expected at most 10m0s",
		},
		{
			name: "a timeout above the bound from a variable", doc: base,
			env:     envMap{bootstrap.EnvShutdownTimeout: "1h"},
			wantErr: "server.shutdown.timeout: invalid value: set by environment variable SEMAPHORE_SHUTDOWN_TIMEOUT",
		},
		{
			name: "a negative file value", doc: base + "server:\n  shutdown: {timeout: -5s}\n",
			wantErr: "invalid duration",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, options(tt.env, nil, false))
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)

			shutdown := cfg.Server.Shutdown
			if tt.wantDrainDelayN {
				require.NotNil(t, shutdown.DrainDelay)
				assert.Equal(t, tt.wantDrainDelay, time.Duration(*shutdown.DrainDelay))
			} else {
				assert.Nil(t, shutdown.DrainDelay)
			}

			if tt.wantTimeoutN {
				require.NotNil(t, shutdown.Timeout)
				assert.Equal(t, tt.wantTimeout, time.Duration(*shutdown.Timeout))
			} else {
				assert.Nil(t, shutdown.Timeout, "unset stays unset: the relay applies the default")
			}
		})
	}
}
