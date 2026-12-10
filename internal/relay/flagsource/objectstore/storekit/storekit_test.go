package storekit_test

import (
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

func TestStatusResult(t *testing.T) {
	t.Parallel()

	const wait = 7 * time.Second

	tests := []struct {
		sentinel  error
		name      string
		reason    string
		status    int
		retryWait time.Duration
		throttled bool
		retryable bool
		throttle  bool
	}{
		{name: "404 is not found", status: http.StatusNotFound, sentinel: objectstore.ErrNotFound},
		{name: "410 is not found", status: http.StatusGone, sentinel: objectstore.ErrNotFound},
		{name: "401 is denied", status: http.StatusUnauthorized, reason: objectstore.ReasonDenied},
		{name: "403 is denied", status: http.StatusForbidden, reason: objectstore.ReasonDenied},
		{
			name: "429 is a throttle", status: http.StatusTooManyRequests, reason: objectstore.ReasonError,
			retryable: true, throttle: true, retryWait: wait,
		},
		{
			name: "503 that the service uses to slow down", status: http.StatusServiceUnavailable, throttled: true,
			reason: objectstore.ReasonError, retryable: true, throttle: true, retryWait: wait,
		},
		{
			name: "500 is retryable and not a throttle", status: http.StatusInternalServerError,
			reason: objectstore.ReasonError, retryable: true, retryWait: wait,
		},
		{
			name: "408 is retryable", status: http.StatusRequestTimeout, reason: objectstore.ReasonError,
			retryable: true, retryWait: wait,
		},
		{name: "400 is denied", status: http.StatusBadRequest, reason: objectstore.ReasonDenied},
		{name: "304 is a failure", status: http.StatusNotModified, reason: objectstore.ReasonError},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := storekit.StatusResult(tt.status, wait, tt.throttled)

			if tt.sentinel != nil {
				require.ErrorIs(t, err, tt.sentinel)

				return
			}

			fetchErr, ok := errors.AsType[*objectstore.FetchError](err)
			require.True(t, ok, "%v", err)

			assert.Equal(t, tt.reason, fetchErr.Reason)
			assert.Equal(t, tt.retryable, fetchErr.Retryable)
			assert.Equal(t, tt.throttle, fetchErr.Throttled)
			assert.Equal(t, tt.retryWait, fetchErr.RetryAfter)
		})
	}
}

func TestCheckCloudSetting(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		bucket   string
		prefix   string
		endpoint string
		wantErr  string
		timeout  time.Duration
	}{
		{name: "a bucket is enough", bucket: "b"},
		{name: "a clean prefix", bucket: "b", prefix: "tenant/a/"},
		{name: "a loopback endpoint over http", bucket: "b", endpoint: "http://127.0.0.1:9000"},
		{name: "a timeout at the bound", bucket: "b", timeout: storekit.MaxCloudRequestTimeout},
		{name: "no bucket", bucket: " ", wantErr: "the bucket or container is required"},
		{name: "an unclean prefix", bucket: "b", prefix: "a/../b", wantErr: "the prefix is not a clean relative path"},
		{
			name:    "a negative timeout",
			bucket:  "b",
			timeout: -time.Second,
			wantErr: "the request timeout is out of bounds",
		},
		{
			name: "a timeout over the bound", bucket: "b", timeout: storekit.MaxCloudRequestTimeout + time.Second,
			wantErr: "the request timeout is out of bounds",
		},
		{name: "an endpoint over plain http", bucket: "b", endpoint: "http://example.com", wantErr: "http"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := storekit.CheckCloudSetting(tt.bucket, tt.prefix, tt.endpoint, tt.timeout)

			if tt.wantErr == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}

// TestSecret: no way to print or encode a secret shows its content.
func TestSecret(t *testing.T) {
	t.Parallel()

	const content = "S3CR3T-VALUE-0123456789"

	secret := storekit.NewSecret(content)

	assert.True(t, secret.IsSet())
	assert.False(t, storekit.NewSecret("").IsSet())
	assert.Equal(t, content, secret.Reveal())

	asJSON, err := jsonv2.Marshal(secret, jsonkit.Wire())
	require.NoError(t, err)

	asYAML, err := yaml.Marshal(secret)
	require.NoError(t, err)

	var logged strings.Builder

	slog.New(slog.NewTextHandler(&logged, nil)).LogAttrs(t.Context(), slog.LevelInfo, "x", slog.Any("secret", secret))

	for name, got := range map[string]string{
		"%v": fmt.Sprintf("<%v>", secret), "%+v": fmt.Sprintf("%+v", secret), "%#v": fmt.Sprintf("%#v", secret),
		"json": string(asJSON), "yaml": string(asYAML),
		"slog": logged.String(),
	} {
		assert.NotEmpty(t, got, name)
		assert.NotContains(t, got, content, name)
	}
}

func TestInterrupted(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	for _, err := range []error{storekit.Interrupted(ctx.Err()), storekit.EndedFailure(ctx)} {
		fetchErr, ok := errors.AsType[*objectstore.FetchError](err)
		require.True(t, ok, "%v", err)

		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, objectstore.ReasonError, fetchErr.Reason)
		assert.True(t, fetchErr.Retryable)
	}
}

func TestReadBody(t *testing.T) {
	t.Parallel()

	short := int64(10)

	tests := []struct {
		sentinel error
		length   *int64
		body     string
		name     string
		limit    int64
		retry    bool
	}{
		{name: "the whole body", body: "abc", limit: 10},
		{name: "a body over the limit", body: strings.Repeat("x", 11), limit: 10, sentinel: objectstore.ErrTooLarge},
		{name: "a body that ends before its length", body: "abc", length: &short, limit: 100, retry: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			data, err := storekit.ReadBody(strings.NewReader(tt.body), tt.length, tt.limit)

			switch {
			case tt.sentinel != nil:
				require.ErrorIs(t, err, tt.sentinel)
			case tt.retry:
				fetchErr, ok := errors.AsType[*objectstore.FetchError](err)
				require.True(t, ok, "%v", err)
				assert.True(t, fetchErr.Retryable)
			default:
				require.NoError(t, err)
				assert.Equal(t, tt.body, string(data))
			}
		})
	}
}

func TestValidRepositorySlug(t *testing.T) {
	t.Parallel()

	tests := []struct {
		slug string
		want bool
	}{
		{slug: "owner/repo", want: true},
		{slug: "my-org.io/flags.v2_x-y", want: true},
		{slug: "a..b/repo", want: true},
		{slug: noInput},
		{slug: "owner"},
		{slug: "owner/"},
		{slug: "/repo"},
		{slug: "./repo"},
		{slug: "owner/."},
		{slug: "owner/.."},
		{slug: "../repo"},
		{slug: "owner/repo/extra"},
	}

	for _, tt := range tests {
		t.Run(tt.slug, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, storekit.ValidRepositorySlug(tt.slug))
		})
	}
}

func TestValidProjectSlug(t *testing.T) {
	t.Parallel()

	tests := []struct {
		slug string
		want bool
	}{
		{slug: "group/project", want: true},
		{slug: "group/sub/sub2/project", want: true},
		{slug: "my-org.io/flags.v2_x-y", want: true},
		{slug: "12345", want: true},
		{slug: "0", want: true},
		{slug: noInput},
		{slug: "group"},
		{slug: "123a"},
		{slug: "-12"},
		{slug: "12/"},
		{slug: "group/"},
		{slug: "/project"},
		{slug: "group//project"},
		{slug: "group/./project"},
		{slug: "group/../project"},
		{slug: "group/sub/.."},
	}

	for _, tt := range tests {
		t.Run(tt.slug, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, storekit.ValidProjectSlug(tt.slug))
		})
	}
}

func TestRetryAfterAt(t *testing.T) {
	t.Parallel()

	now := time.Date(2030, time.March, 15, 10, 30, 0, 0, time.UTC)

	tests := []struct {
		name  string
		input string
		want  time.Duration
	}{
		{name: "a date ahead", input: now.Add(30 * time.Second).Format(http.TimeFormat), want: 30 * time.Second},
		{name: "a date behind", input: now.Add(-time.Minute).Format(http.TimeFormat), want: 0},
		{name: "a date over the bound", input: now.Add(time.Hour).Format(http.TimeFormat), want: time.Minute},
		{name: "seconds", input: "12", want: 12 * time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, storekit.RetryAfterAt(tt.input, time.Minute, now))
		})
	}
}

func TestWholeSecond(t *testing.T) {
	t.Parallel()

	when := time.Date(2025, time.March, 15, 10, 30, 0, 987000000, time.UTC)

	assert.Equal(t, time.Date(2025, time.March, 15, 10, 30, 0, 0, time.UTC), storekit.WholeSecond(when))
}

const (
	urlA    = "https://a.example/x"
	urlB    = "https://a.example/y"
	noInput = ""
)

func TestCheckHTTPHeaderName(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		input string
		want  bool
	}{
		{name: "a token", input: "X-Api-Key", want: true},
		{name: "an empty name", input: noInput},
		{name: "a space", input: "X Api"},
		{name: "a colon", input: "X:Api"},
		{name: "a name the store sets", input: "host"},
		{name: "a name the store sets, any case", input: "user-AGENT"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := storekit.CheckHTTPHeaderName(tt.input)

			assert.Equal(t, tt.want, err == nil, "%v", err)

			if !tt.want {
				require.ErrorIs(t, err, storekit.ErrHTTPHeader)
			}
		})
	}
}

func TestCheckHTTPHeaderValue(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		input string
		want  bool
	}{
		{name: "a value", input: "Bearer abc", want: true},
		{name: "a tab", input: "a\tb", want: true},
		{name: "an empty value", input: noInput},
		{name: "a line feed", input: "a\nb"},
		{name: "a delete character", input: "a\x7fb"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := storekit.CheckHTTPHeaderValue(tt.input)

			assert.Equal(t, tt.want, err == nil, "%v", err)
		})
	}
}

func TestHTTPRedirectPolicy(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		first  string
		target string
		limit  int
		want   bool
	}{
		{name: "the same origin", first: urlA, target: urlB, limit: 3, want: true},
		{
			name:   "the default port written out",
			first:  urlA,
			target: "https://a.example:443/y",
			limit:  3,
			want:   true,
		},
		{
			name:   "the upgrade of http on 80",
			first:  "http://a.example/x",
			target: urlB,
			limit:  3,
			want:   true,
		},
		{name: "another host", first: urlA, target: "https://b.example/y", limit: 3},
		{name: "another port", first: urlA, target: "https://a.example:8443/y", limit: 3},
		{name: "a lower scheme", first: urlA, target: "http://a.example/y", limit: 3},
		{
			name:   "an address with credentials",
			first:  urlA,
			target: "https://u:" + testsecret.Decode("cA==") + "@a.example/y",
			limit:  3,
		},
		{name: "no redirect allowed", first: urlA, target: urlB, limit: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			first, err := url.Parse(tt.first)
			require.NoError(t, err)

			target, err := url.Parse(tt.target)
			require.NoError(t, err)

			err = storekit.HTTPRedirectPolicy(tt.limit)(
				&http.Request{URL: target}, []*http.Request{{URL: first}},
			)

			assert.Equal(t, tt.want, err == nil, "%v", err)

			if !tt.want {
				require.ErrorIs(t, err, storekit.ErrHTTPRedirectRefused)
			}
		})
	}
}

func TestRetryAfter(t *testing.T) {
	t.Parallel()

	const bound = time.Minute

	tests := []struct {
		name  string
		input string
		want  time.Duration
	}{
		{name: "seconds", input: "12", want: 12 * time.Second},
		{name: "spaces around", input: " 5 ", want: 5 * time.Second},
		{name: "over the bound", input: "99999", want: bound},
		{name: "a number too large for 64 bits", input: "99999999999999999999999", want: bound},
		{name: "negative", input: "-4", want: 0},
		{name: "an empty retry-after", input: noInput, want: 0},
		{name: "text", input: "soon", want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, storekit.RetryAfter(tt.input, bound))
		})
	}
}

// mongoTeam is the database of the collection rows.
const mongoTeam = "team"

func TestValidMongoDatabase(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   string
		want bool
	}{
		{name: "a plain name", in: "flags", want: true},
		{name: "digits, dash and underscore", in: "team-1_flags", want: true},
		{name: "the longest name", in: strings.Repeat("a", storekit.MaxMongoDatabase), want: true},
		{name: "one byte too long", in: strings.Repeat("a", storekit.MaxMongoDatabase+1)},
		{name: "no name", in: ""},
		{name: "a dot", in: "a.b"},
		{name: "a space", in: "a b"},
		{name: "slash in the name", in: "a/b/c"},
		{name: "a backslash", in: `a\b`},
		{name: "a dollar", in: "a$b"},
		{name: "a double quote", in: `a"b`},
		{name: "a star", in: "a*b"},
		{name: "an angle bracket", in: "a<b"},
		{name: "a colon", in: "a:b"},
		{name: "a pipe", in: "a|b"},
		{name: "a question mark", in: "a?b"},
		{name: "control byte", in: "a\x01b"},
		{name: "a NUL", in: "a\x00b"},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tcase.want, storekit.ValidMongoDatabase(tcase.in))
		})
	}
}

func TestValidMongoCollection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		database string
		in       string
		want     bool
	}{
		{name: "a plain name", database: mongoTeam, in: "checkout", want: true},
		{name: "a dotted name", database: mongoTeam, in: "team.flags", want: true},
		{
			name:     "the longest namespace",
			database: "db",
			in:       strings.Repeat("c", storekit.MaxMongoNamespace-3),
			want:     true,
		},
		{name: "one byte over the namespace", database: "db", in: strings.Repeat("c", storekit.MaxMongoNamespace-2)},
		{name: "no name", database: mongoTeam, in: ""},
		{name: "a dollar", database: mongoTeam, in: "a$b"},
		{name: "slash in the name", database: mongoTeam, in: "a/b/c"},
		{name: "a backslash", database: mongoTeam, in: `a\b`},
		{name: "control byte", database: mongoTeam, in: "a\tb"},
		{name: "the system namespace", database: mongoTeam, in: "system.users"},
		{name: "a name that only starts like it", database: mongoTeam, in: "systems", want: true},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tcase.want, storekit.ValidMongoCollection(tcase.database, tcase.in))
		})
	}
}

// pgTable is the table of the rows of the PostgreSQL names.
const pgTable = "things"

func TestValidPostgresIdentifier(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   string
		want bool
	}{
		{name: "a lower case name", in: pgTable, want: true},
		{name: "mixed case, digits, underscore and dollar", in: "_Team_1$flags", want: true},
		{name: "a name that starts with a digit", in: "1flags", want: true},
		{name: "a dash", in: "my-flags", want: true},
		{name: "a space in the name", in: "my flags", want: true},
		{name: "a double quote", in: `a"b`, want: true},
		{name: "a single quote", in: "a'b", want: true},
		{name: "a statement", in: "flags; DROP TABLE x --", want: true},
		{name: "a dot in the name", in: "a.c", want: true},
		{name: "unicode letters", in: "th\u00e4ngs", want: true},
		{name: "a newline", in: "a\vb", want: true},
		{name: "the longest name", in: strings.Repeat("a", storekit.MaxPostgresIdentifier), want: true},
		{
			name: "the longest name in unicode",
			in:   strings.Repeat("\u00e4", storekit.MaxPostgresIdentifier/2),
			want: true,
		},
		{name: "one byte too long", in: strings.Repeat("a", storekit.MaxPostgresIdentifier+1)},
		{name: "a name of unicode over the bytes", in: strings.Repeat("\u00e4", storekit.MaxPostgresIdentifier/2+1)},
		{name: "an empty name", in: ""},
		{name: "a NUL", in: "a\x00b"},
		{name: "invalid UTF-8", in: "a\xffb"},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tcase.want, storekit.ValidPostgresIdentifier(tcase.in))
		})
	}
}

func TestParsePostgresKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		key    string
		want   storekit.PostgresKey
		wantOK bool
	}{
		{name: "a table", key: "things.json", want: storekit.PostgresKey{Table: pgTable}, wantOK: true},
		{
			name: "a table of a schema", key: "app.things.json", wantOK: true,
			want: storekit.PostgresKey{Schema: "app", Table: pgTable},
		},
		{
			name: "a flag set of a table", key: "things/team a.json", wantOK: true,
			want: storekit.PostgresKey{Table: pgTable, Flagset: "team a"},
		},
		{
			name: "a flag set of a table of a schema", key: "app.things/m/n.json", wantOK: true,
			want: storekit.PostgresKey{Schema: "app", Table: pgTable, Flagset: "m/n"},
		},
		{
			name: "a flag set with unicode", key: "things/fä.json", wantOK: true,
			want: storekit.PostgresKey{Table: pgTable, Flagset: "fä"},
		},
		{name: "a dash", key: "my-flags.json", wantOK: true, want: storekit.PostgresKey{Table: "my-flags"}},
		{
			name: "a table with a statement in its name", key: "flags; DROP TABLE x --.json", wantOK: true,
			want: storekit.PostgresKey{Table: "flags; DROP TABLE x --"},
		},
		{name: "a quote", key: `fl"ags.json`, wantOK: true, want: storekit.PostgresKey{Table: `fl"ags`}},
		{
			name: "a schema with a space", key: "my app.things.json", wantOK: true,
			want: storekit.PostgresKey{Schema: "my app", Table: pgTable},
		},
		{name: "no suffix", key: "things"},
		{name: "the wrong suffix", key: "things.yaml"},
		{name: "only the suffix", key: ".json"},
		{name: "a dot in the table name is no name", key: "a.b.c.json"},
		{name: "an empty schema", key: ".flags.json"},
		{name: "an empty table of a schema", key: "app..json"},
		{name: "an empty flag set", key: "things/.json"},
		{name: "a NUL in the table", key: "th\x00ings.json"},
		{name: "invalid UTF-8 in the table", key: "th\xffings.json"},
		{name: "a control character in the flag set", key: "things/a\x00b.json"},
		{name: "invalid UTF-8 in the flag set", key: "things/\xff.json"},
		{name: "a table too long", key: strings.Repeat("t", storekit.MaxPostgresIdentifier+1) + ".json"},
		{name: "a schema too long", key: strings.Repeat("t", storekit.MaxPostgresIdentifier+1) + ".things.json"},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			got, ok := storekit.ParsePostgresKey(tcase.key)
			assert.Equal(t, tcase.wantOK, ok)
			assert.Equal(t, tcase.want, got)
		})
	}
}
