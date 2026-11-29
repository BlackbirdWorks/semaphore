package bootstrap_test

import (
	"io/fs"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
)

const (
	serverDoc    = "version: 2\nserver:\n"
	socketKey    = "server.unixSocketPath"
	socketModeKy = "server.unixSocketMode"
	socketOK     = "  unixSocketPath: /run/semaphore/api.sock\n"
	opsName      = "ops"
	apiAddr      = ":9000"
	opsListener  = "  listeners:\n    - {name: ops, address: \":1032\", role: ops}\n"
)

// path90 is 90 bytes: the longest path that is accepted.
const path90 = "/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

func TestServer_UnixSocket(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr       error
		flags         bootstrap.Overrides
		name          string
		doc           string
		wantErrPath   string
		wantMode      string
		wantListeners []bootstrap.Listener
	}{
		{name: "a socket replaces the default listener", doc: socketOK, wantMode: "0660"},
		{name: "a mode of three digits", doc: socketOK + "  unixSocketMode: \"600\"\n", wantMode: "600"},
		{name: "a mode of four digits", doc: socketOK + "  unixSocketMode: \"0640\"\n", wantMode: "0640"},
		{name: "the widest mode", doc: socketOK + "  unixSocketMode: \"0777\"\n", wantMode: "0777"},
		{
			name: "an ops listener beside the socket", doc: socketOK + opsListener, wantMode: "0660",
			wantListeners: []bootstrap.Listener{{
				Name: opsName, Address: ":1032", Role: bootstrap.RoleOps, Protocols: []string{bootstrap.ProtocolHTTP1},
			}},
		},
		{
			name: "the ops flag adds no default api listener", doc: socketOK, wantMode: "0660",
			flags: bootstrap.Overrides{OpsListen: ":1033"},
			wantListeners: []bootstrap.Listener{{
				Name: opsName, Address: ":1033", Role: bootstrap.RoleOps, Protocols: []string{bootstrap.ProtocolHTTP1},
			}},
		},
		{name: "a path of 90 bytes", doc: "  unixSocketPath: " + path90 + "\n", wantMode: "0660"},
		{
			name: "an api listener and a socket", wantErr: bootstrap.ErrInvalidValue, wantErrPath: socketKey,
			doc: socketOK + "  listeners:\n    - {name: web, address: \"" + apiAddr + "\"}\n",
		},
		{
			name: "the listen flag and a socket", wantErr: bootstrap.ErrInvalidValue, wantErrPath: socketKey,
			doc: socketOK, flags: bootstrap.Overrides{Listen: apiAddr},
		},
		{
			name: "a mode without a socket", wantErr: bootstrap.ErrMissingValue, wantErrPath: socketModeKy,
			doc: "  unixSocketMode: \"0660\"\n",
		},
		{
			name: "no api listener and no socket", wantErr: bootstrap.ErrMissingValue, wantErrPath: "server.listeners",
			doc: opsListener,
		},
		{
			name: "a relative path", wantErr: bootstrap.ErrInvalidValue, wantErrPath: socketKey,
			doc: "  unixSocketPath: run/api.sock\n",
		},
		{
			name: "a path that is not clean", wantErr: bootstrap.ErrInvalidValue, wantErrPath: socketKey,
			doc: "  unixSocketPath: /run/../api.sock\n",
		},
		{
			name: "a path with a trailing slash", wantErr: bootstrap.ErrInvalidValue, wantErrPath: socketKey,
			doc: "  unixSocketPath: /run/api.sock/\n",
		},
		{
			name: "the root", wantErr: bootstrap.ErrInvalidValue, wantErrPath: socketKey,
			doc: "  unixSocketPath: /\n",
		},
		{
			name: "a path of 91 bytes", wantErr: bootstrap.ErrInvalidValue, wantErrPath: socketKey,
			doc: "  unixSocketPath: " + path90 + "a\n",
		},
		{
			name: "a path with a NUL byte", wantErr: bootstrap.ErrInvalidValue, wantErrPath: socketKey,
			doc: "  unixSocketPath: \"/run/a\\0b.sock\"\n",
		},
		{
			name: "a mode with a letter", wantErr: bootstrap.ErrInvalidValue, wantErrPath: socketModeKy,
			doc: socketOK + "  unixSocketMode: rw\n",
		},
		{
			name:        "a mode with a digit that is not octal",
			wantErr:     bootstrap.ErrInvalidValue,
			wantErrPath: socketModeKy,
			doc:         socketOK + "  unixSocketMode: \"0680\"\n",
		},
		{
			name: "a mode of two digits", wantErr: bootstrap.ErrInvalidValue, wantErrPath: socketModeKy,
			doc: socketOK + "  unixSocketMode: \"66\"\n",
		},
		{
			name: "a mode of five digits", wantErr: bootstrap.ErrInvalidValue, wantErrPath: socketModeKy,
			doc: socketOK + "  unixSocketMode: \"00660\"\n",
		},
		{
			name: "a mode above 0777", wantErr: bootstrap.ErrInvalidValue, wantErrPath: socketModeKy,
			doc: socketOK + "  unixSocketMode: \"1777\"\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(serverDoc+tt.doc), &tt.flags, options(nil, nil, false))

			if tt.wantErr != nil {
				require.Error(t, err)
				assert.NotNil(t, findError(t, err, tt.wantErr, tt.wantErrPath))

				// a tool that only reads the file does not serve it, but the values stay checked
				skip := options(nil, nil, false)
				skip.SkipRelayChecks = true

				_, err = bootstrap.Parse([]byte(serverDoc+tt.doc), &tt.flags, skip)
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantMode, cfg.Server.UnixSocketMode)
			assert.Equal(t, tt.wantListeners, cfg.Server.Listeners)
		})
	}
}

func TestParseUnixSocketMode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		mode    string
		want    fs.FileMode
		wantErr bool
	}{
		{name: "empty is the default", mode: "", want: 0o660},
		{name: "three digits", mode: "600", want: 0o600},
		{name: "four digits", mode: "0640", want: 0o640},
		{name: "zero", mode: "000", want: 0},
		{name: "the widest", mode: "0777", want: 0o777},
		{name: "above the widest", mode: "1000", wantErr: true},
		{name: "not octal", mode: "0888", wantErr: true},
		{name: "a name", mode: "rwx", wantErr: true},
		{name: "a sign", mode: "+660", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := bootstrap.ParseUnixSocketMode(tt.mode)
			if tt.wantErr {
				require.ErrorIs(t, err, bootstrap.ErrInvalidValue)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
