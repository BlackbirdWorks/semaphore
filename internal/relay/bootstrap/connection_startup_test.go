package bootstrap_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

// wantFailGone is the refusal of the retired value fail.
const wantFailGone = "startup: fail is gone: use startup: wait"

func TestConnection_Startup(t *testing.T) {
	t.Parallel()

	head := "version: 2\nconnections:\n  c:\n"

	tests := map[string]struct {
		doc         string
		want        bootstrap.Startup
		wantErrText string
	}{
		"valkey wait": {
			doc: head + "    type: valkey\n    addresses: [\"a:1\"]\n    startup: wait\n", want: bootstrap.StartupWait,
		},
		"redis wait": {
			doc: head + "    type: redis\n    addresses: [\"a:1\"]\n    startup: wait\n", want: bootstrap.StartupWait,
		},
		"redis fail is gone": {
			doc:         head + "    type: redis\n    addresses: [\"a:1\"]\n    startup: fail\n",
			wantErrText: wantFailGone,
		},
		"valkey fail is gone": {
			doc:         head + "    type: valkey\n    addresses: [\"a:1\"]\n    startup: fail\n",
			wantErrText: wantFailGone,
		},
		"s3 fail is gone": {
			doc:         head + "    type: s3\n    bucket: b\n    region: eu-west-1\n    startup: fail\n",
			wantErrText: wantFailGone,
		},
		"valkey fail through an alias is gone": {
			doc:         head + "    type: valkey\n    addresses: [&f \"fail\"]\n    startup: *f\n",
			wantErrText: wantFailGone,
		},
		"s3 skip through an alias loads": {
			doc: head + "    type: s3\n    bucket: &k skip\n    region: eu-west-1\n    startup: *k\n",
		},
		"valkey absent": {doc: head + "    type: valkey\n    addresses: [\"a:1\"]\n"},
		"valkey skip": {
			doc: head + "    type: valkey\n    addresses: [\"a:1\"]\n    startup: skip\n", want: bootstrap.StartupSkip,
		},
		"s3 skip loads": {doc: head + "    type: s3\n    bucket: b\n    region: eu-west-1\n    startup: skip\n"},
		"bad value": {
			doc:         head + "    type: valkey\n    addresses: [\"a:1\"]\n    startup: later\n",
			wantErrText: "startup",
		},
		"unsupported kind": {
			doc:         head + "    type: s3\n    bucket: b\n    region: eu-west-1\n    startup: wait\n",
			wantErrText: "startup: wait is not supported for connections of this type",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			})
			if tt.wantErrText != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErrText)

				return
			}

			require.NoError(t, err)

			conn := cfg.Connections["c"]
			assert.Equal(t, tt.want, conn.Startup())
		})
	}
}
