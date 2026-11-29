package bootstrap_test

import (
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
