package bootstrap_test

import (
	"io/fs"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
)

const (
	tlsCertPath = "/c.pem"
	tlsKeyPath  = "/k.pem"
)

func TestListener_TLS(t *testing.T) {
	t.Parallel()

	const (
		head     = "version: 2\nserver:\n  listeners:\n"
		tlsBlock = ", tls: {certFile: /c.pem, keyFile: /k.pem}}\n"
		apiPath  = "server.listeners[0]"
	)

	listener := func(protocols string) string {
		return "    - {name: api, address: \":1031\", protocols: [" + protocols + "]"
	}

	tls12 := &bootstrap.TLS{CertFile: tlsCertPath, KeyFile: tlsKeyPath, MinVersion: bootstrap.TLSVersion12}

	tls13 := &bootstrap.TLS{CertFile: tlsCertPath, KeyFile: tlsKeyPath, MinVersion: bootstrap.TLSVersion13}
	tests := []struct {
		wantTLS       *bootstrap.TLS
		wantErr       error
		name          string
		doc           string
		wantErrPath   string
		wantProtocols []string
	}{
		{
			name: "h2 with tls, default minimum version", doc: head + listener("h2") + tlsBlock,
			wantProtocols: []string{bootstrap.ProtocolH2},
			wantTLS:       tls12,
		},
		{
			name: "http1 and h2 with tls 1.3", doc: head + listener("http1, h2") +
				", tls: {certFile: /c.pem, keyFile: /k.pem, minVersion: \"1.3\"}}\n",
			wantProtocols: []string{bootstrap.ProtocolHTTP1, bootstrap.ProtocolH2},
			wantTLS:       tls13,
		},
		{
			name: "tls without protocols is https with http1", doc: head + listener("") + tlsBlock,
			wantProtocols: []string{bootstrap.ProtocolHTTP1},
			wantTLS:       tls12,
		},
		{
			name: "h2c without tls", doc: head + listener("h2c") + "}\n",
			wantProtocols: []string{bootstrap.ProtocolH2C},
		},
		{
			name: "h2 without tls is self-signed", doc: head + listener("h2") + "}\n",
			wantProtocols: []string{bootstrap.ProtocolH2},
		},
		{
			name:          "tls block without files is self-signed",
			doc:           head + listener("h2") + ", tls: {minVersion: \"1.3\"}}\n",
			wantProtocols: []string{bootstrap.ProtocolH2},
			wantTLS:       &bootstrap.TLS{MinVersion: bootstrap.TLSVersion13},
		},
		{
			name:          "self-signed hosts",
			doc:           head + listener("h2") + ", tls: {selfSigned: {hosts: [relay.internal, \"10.0.0.7\"]}}}\n",
			wantProtocols: []string{bootstrap.ProtocolH2},
			wantTLS: &bootstrap.TLS{
				MinVersion: bootstrap.TLSVersion12,
				SelfSigned: &bootstrap.SelfSigned{Hosts: []string{"relay.internal", "10.0.0.7"}},
			},
		},
		{
			name:        "self-signed host that is not a name",
			doc:         head + listener("h2") + ", tls: {selfSigned: {hosts: [\"a b\"]}}}\n",
			wantErr:     bootstrap.ErrInvalidValue,
			wantErrPath: apiPath + ".tls.selfSigned.hosts[0]",
		},
		{
			name: "self-signed beside files", doc: head + listener("h2") +
				", tls: {certFile: /c.pem, keyFile: /k.pem, selfSigned: {hosts: [a]}}}\n",
			wantErr: bootstrap.ErrInvalidValue, wantErrPath: apiPath + ".tls.selfSigned",
		},
		{
			name: "files and cert together", doc: head + listener("h2") +
				", tls: {certFile: /c.pem, keyFile: /k.pem, cert: {fromEnv: C}, key: {fromEnv: K}}}\n",
			wantErr: bootstrap.ErrInvalidValue, wantErrPath: apiPath + ".tls",
		},
		{
			name: "cert without key", doc: head + listener("h2") + ", tls: {cert: {fromEnv: C}}}\n",
			wantErr: bootstrap.ErrMissingValue, wantErrPath: apiPath + ".tls.key",
		},
		{
			name: "key without cert", doc: head + listener("h2") + ", tls: {key: {fromEnv: K}}}\n",
			wantErr: bootstrap.ErrMissingValue, wantErrPath: apiPath + ".tls.cert",
		},
		{
			name: "cert from a bad variable name", doc: head + listener("h2") +
				", tls: {cert: {fromEnv: \"a b\"}, key: {fromEnv: K}}}\n",
			wantErr: bootstrap.ErrInvalidSecret, wantErrPath: apiPath + ".tls.cert.fromEnv",
		},
		{
			name: "h2c beside h2", doc: head + listener("h2c, h2") + "}\n",
			wantErr: bootstrap.ErrInvalidValue, wantErrPath: apiPath + ".protocols[0]",
		},
		{
			name: "h2c with tls", doc: head + listener("h2c") + tlsBlock,
			wantErr: bootstrap.ErrInvalidValue, wantErrPath: apiPath + ".protocols[0]",
		},
		{
			name: "h2 twice", doc: head + listener("h2, h2") + tlsBlock,
			wantErr: bootstrap.ErrDuplicateName, wantErrPath: apiPath + ".protocols[1]",
		},
		{
			name: "no certificate file", doc: head + listener("h2") + ", tls: {keyFile: /k.pem}}\n",
			wantErr: bootstrap.ErrMissingValue, wantErrPath: apiPath + ".tls.certFile",
		},
		{
			name: "no key file", doc: head + listener("h2") + ", tls: {certFile: /c.pem}}\n",
			wantErr: bootstrap.ErrMissingValue, wantErrPath: apiPath + ".tls.keyFile",
		},
		{
			name: "minimum version 1.1", doc: head + listener("h2") +
				", tls: {certFile: /c.pem, keyFile: /k.pem, minVersion: \"1.1\"}}\n",
			wantErr: bootstrap.ErrInvalidValue, wantErrPath: apiPath + ".tls.minVersion",
		},
		{
			name: "unknown key in tls", doc: head + listener("h2") +
				", tls: {certFile: /c.pem, keyFile: /k.pem, password: x}}\n",
			wantErr: bootstrap.ErrUnknownKey, wantErrPath: apiPath + ".tls.password",
		},
		{
			name: "the unix socket beside an ops listener with tls",
			doc: "version: 2\nserver:\n  unixSocketPath: /run/s.sock\n  listeners:\n" +
				"    - {name: ops, address: \":1032\", role: ops" + tlsBlock,
			wantProtocols: []string{bootstrap.ProtocolHTTP1},
			wantTLS:       tls12,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, options(nil, nil, false))

			if tt.wantErr != nil {
				require.Error(t, err)
				assert.NotNil(t, findError(t, err, tt.wantErr, tt.wantErrPath))

				return
			}

			require.NoError(t, err)
			require.Len(t, cfg.Server.Listeners, 1)
			assert.Equal(t, tt.wantProtocols, cfg.Server.Listeners[0].Protocols)
			assert.Equal(t, tt.wantTLS, cfg.Server.Listeners[0].TLS)
		})
	}
}

// tls.selfSigned.hosts holds DNS names and addresses only: what a certificate can not hold is refused at the key.
func TestListener_TLSSelfSignedHosts(t *testing.T) {
	t.Parallel()

	const (
		head     = "version: 2\nserver:\n  listeners:\n    - {name: api, address: \":1031\", tls: {selfSigned: {hosts: ["
		hostPath = "server.listeners[0].tls.selfSigned.hosts[0]"
	)

	label63 := strings.Repeat("a", 63)

	tests := []struct {
		name    string
		host    string
		wantErr bool
	}{
		{name: "dns name", host: "relay.internal"},
		{name: "wildcard", host: "*.example.com"},
		{name: "ipv4", host: "10.0.0.7"},
		{name: "ipv6", host: "2001:db8::7"},
		{name: "label of 63", host: label63 + ".example"},
		{name: "empty", host: `""`, wantErr: true},
		{name: "space", host: `"a b"`, wantErr: true},
		{name: "empty label", host: "a..b", wantErr: true},
		{name: "leading hyphen", host: "-a.example", wantErr: true},
		{name: "trailing dot", host: `"a.example."`, wantErr: true},
		{name: "label of 64", host: strings.Repeat("a", 64) + ".example", wantErr: true},
		{name: "longer than 253", host: strings.Repeat(label63+".", 4) + "ab", wantErr: true},
		{name: "wildcard alone", host: `"*"`, wantErr: true},
		{name: "wildcard inside", host: `"a.*.example"`, wantErr: true},
		{name: "control character", host: `"a\u0001b"`, wantErr: true},
		{name: "not ascii", host: `"relais-é"`, wantErr: true},
		{name: "address with a zone", host: `"fe80::1%eth0"`, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := bootstrap.Parse([]byte(head+quoted(tt.host)+"]}}}\n"), nil, options(nil, nil, false))

			if tt.wantErr {
				require.Error(t, err)
				assert.NotNil(t, findError(t, err, bootstrap.ErrInvalidValue, hostPath))

				return
			}

			require.NoError(t, err)
		})
	}

	t.Run("more than 32 hosts", func(t *testing.T) {
		t.Parallel()

		hosts := strings.TrimSuffix(strings.Repeat("a.example, ", 33), ", ")
		_, err := bootstrap.Parse([]byte(head+hosts+"]}}}\n"), nil, options(nil, nil, false))
		require.Error(t, err)
		assert.NotNil(t, findError(t, err, bootstrap.ErrInvalidValue, "server.listeners[0].tls.selfSigned.hosts"))
	})

	t.Run("fromFile for cert and key", func(t *testing.T) {
		t.Parallel()

		doc := "version: 2\nserver:\n  listeners:\n    - {name: api, address: \":1031\", " +
			"tls: {cert: {fromFile: /c.pem}, key: {fromFile: /k.pem}}}\n"
		_, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
		require.Error(t, err)
		assert.NotNil(t, findError(t, err, bootstrap.ErrInvalidValue, "server.listeners[0].tls.cert"))
		assert.NotNil(t, findError(t, err, bootstrap.ErrInvalidValue, "server.listeners[0].tls.key"))
	})
}

// quoted writes the host as a YAML string, unless the table already quotes it.
func quoted(host string) string {
	if strings.HasPrefix(host, `"`) {
		return host
	}

	return `"` + host + `"`
}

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
