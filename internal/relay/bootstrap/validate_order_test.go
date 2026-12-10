package bootstrap_test

import (
	"testing"

	"github.com/blackbirdworks/semaphore/internal/testsecret"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

const connPrefix = "connections.c."

// A section that is refused as a whole reports the conflict first and none of its own problems: one cause, no noise.
func TestParse_RefusedSectionReportsOneCause(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		body      string
		wantPaths []string
	}{
		{
			name:      "sentinel next to addresses, the sentinel also broken",
			body:      "addresses: [\"h:1\"], db: -1, sentinel: {addresses: [\"s\"]}",
			wantPaths: []string{connPrefix + "addresses", connPrefix + "db"},
		},
		{
			name:      "the sentinel alone is checked",
			body:      "sentinel: {addresses: [\"s\"]}",
			wantPaths: []string{connPrefix + "sentinel.addresses[0]", connPrefix + "sentinel.masterName"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := "version: 2\nconnections:\n  c: {type: redis, " + tt.body + "}\n"
			_, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
			require.Error(t, err)

			var paths []string
			for _, item := range pathErrors(err) {
				paths = append(paths, item.Path)
			}

			assert.Equal(t, tt.wantPaths, paths)
		})
	}
}

// The range of a timeout states both ends.
func TestParse_RangeNamesBothEnds(t *testing.T) {
	t.Parallel()

	doc := "version: 2\nconnections:\n  c: {type: valkey, addresses: [\"h:1\"], timeouts: {io: 2h}}\n"
	_, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))

	require.ErrorIs(t, err, bootstrap.ErrInvalidValue)
	assert.Contains(t, err.Error(), "expected a duration from 1s to 1m")
}

// A plain secret is refused unless the options allow it, and then it must not be empty.
func TestParse_InlineSecretFollowsTheOptions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr     error
		name        string
		secret      string
		allowInline bool
	}{
		{name: "refused", secret: testsecret.Decode("aHVudGVyMg=="), wantErr: bootstrap.ErrInlineSecret},
		{name: "refused, empty or not", secret: `""`, wantErr: bootstrap.ErrInlineSecret},
		{name: "allowed", secret: testsecret.Decode("aHVudGVyMg=="), allowInline: true},
		{name: "allowed but empty", secret: `""`, allowInline: true, wantErr: bootstrap.ErrMissingValue},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := "version: 2\nconnections:\n  c: {type: redis, addresses: [\"h:1\"], password: " + tt.secret + "}\n"
			_, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, tt.allowInline))

			if tt.wantErr == nil {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, tt.wantErr)
			assert.Len(t, pathErrors(err), 1)
		})
	}
}

// The notifiers still check their secrets by hand: the same rules as the tags.
func TestParse_NotifierSecretFollowsTheOptions(t *testing.T) {
	t.Parallel()

	doc := "version: 2\nnotifiers:\n  n: {kind: slack, webhookUrl: \"\"}\n"

	_, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, true))
	require.ErrorIs(t, err, bootstrap.ErrMissingValue)

	_, err = bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
	require.ErrorIs(t, err, bootstrap.ErrInlineSecret)
}

// The key prefix refuses the four ASCII blanks only, as it always did; an address refuses every white space.
func TestParse_KeyPrefixAndAddressWhiteSpace(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		body     string
		wantPath string
		wantErr  bool
	}{
		{name: "a plain prefix", body: `keyPrefix: "app:"`},
		{name: "a no-break space in the prefix", body: "keyPrefix: \"a b\""},
		{name: "a space in the prefix", body: `keyPrefix: "a b"`, wantErr: true, wantPath: connPrefix + "keyPrefix"},
		{name: "a tab in the prefix", body: `keyPrefix: "a\tb"`, wantErr: true, wantPath: connPrefix + "keyPrefix"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := "version: 2\nconnections:\n  c: {type: redis, addresses: [\"h:1\"], " + tt.body + "}\n"
			_, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))

			if !tt.wantErr {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, bootstrap.ErrInvalidValue)
			assert.Equal(t, tt.wantPath, pathErrors(err)[0].Path)
		})
	}
}

// An exporter's overflow policy names the allowed values; the errors of a map come out in one order every time.
func TestParse_ExporterMessagesAndOrder(t *testing.T) {
	t.Parallel()

	const head = "version: 2\nexporters:\n  ex: {kind: webhook, endpointUrl: {fromEnv: U}, "

	_, err := bootstrap.Parse(
		[]byte(head+"overflowPolicy: sideways}\n"),
		nil,
		options(envMap{"U": "https://h/x"}, nil, false),
	)
	require.ErrorIs(t, err, bootstrap.ErrInvalidValue)
	assert.Contains(t, err.Error(), "allowed values: dropNewest, dropOldest or block")

	doc := head + "headers: {d: x4, a: x1, c: x3, b: x2, e: x5, f: x6}}\n"

	var first []string

	for range 100 {
		_, err = bootstrap.Parse([]byte(doc), nil, options(envMap{"U": "https://h/x"}, nil, false))
		require.ErrorIs(t, err, bootstrap.ErrInlineSecret)

		found := pathErrors(err)
		paths := make([]string, 0, len(found))

		for _, item := range found {
			paths = append(paths, item.Path)
		}

		if first == nil {
			first = paths
			require.Equal(t, "exporters.ex.headers.a", paths[0])

			continue
		}

		require.Equal(t, first, paths)
	}
}

// A header key that holds brackets and dots gets exactly the path that the hand-written checks gave it, also when the
// violation is below the key (an invalid environment name of the secret).
func TestParse_HeaderKeysWithBracketsKeepTheirPath(t *testing.T) {
	t.Parallel()

	tests := []struct {
		key string
	}{
		{key: "a]"}, {key: "a].b"}, {key: "a[0].b"}, {key: "a].b]"}, {key: "x][y"}, {key: "x[y].z"}, {key: "a.b"},
	}

	for _, tt := range tests {
		t.Run(tt.key, func(t *testing.T) {
			t.Parallel()

			doc := "version: 2\nexporters:\n  evals-webhook:\n    kind: webhook\n    endpointUrl: {fromEnv: U}\n" +
				"    headers:\n      \"" + tt.key + "\": {fromEnv: 1bad}\n      other: {fromEnv: GOOD}\n      a: {fromEnv: GOOD}\n"

			_, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
			require.Error(t, err)

			reasons := pathErrors(err)
			require.Len(t, reasons, 1, err.Error())
			assert.Equal(t, "exporters.evals-webhook.headers."+tt.key+".fromEnv", reasons[0].Path)
		})
	}
}
