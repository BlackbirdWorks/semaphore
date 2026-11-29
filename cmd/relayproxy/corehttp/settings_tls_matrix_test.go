package corehttp_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/corehttp"
)

// The sources a listener can end up with, as the server sees them.
const (
	srcCleartext  = "cleartext"
	srcSelfSigned = "selfSigned"
	srcFiles      = "files"
	srcEnv        = "env"
)

// outcome is what a file gives: a source, or an error that names the keys.
type outcome struct {
	source  string
	wantErr string
}

func src(source string) outcome { return outcome{source: source} }

func fails(keys string) outcome { return outcome{wantErr: keys} }

// source reads the source of the listener from what the server gets.
func sourceOf(t *testing.T, doc string, env map[string]string) (string, error) {
	t.Helper()

	opts := bootstrap.LoadOptions{LookupEnv: func(name string) (string, bool) {
		v, ok := env[name]

		return v, ok
	}}

	cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
	if err != nil {
		return "", err
	}

	settings, err := corehttp.SettingsWithSecrets(cfg, "v", opts)
	if err != nil {
		return "", err
	}

	switch tlsSettings := settings.TLS; {
	case tlsSettings == nil:
		return srcCleartext, nil
	case tlsSettings.CertFile != "":
		return srcFiles, nil
	case tlsSettings.CertPEM != "":
		return srcEnv, nil
	default:
		return srcSelfSigned, nil
	}
}

// Every combination of the protocols and of the tls block either gives one stated source or an error that names the
// keys.
func TestListenerTLS_sourceMatrix(t *testing.T) {
	t.Parallel()

	const (
		head   = "version: 2\nserver:\n  listeners:\n    - {name: api, address: \"127.0.0.1:1031\""
		pair   = "certFile: /c.pem, keyFile: /k.pem"
		refs   = "cert: {fromEnv: CERT}, key: {fromEnv: KEY}"
		apiTLS = "server.listeners[0].tls"
	)

	env := map[string]string{"CERT": "cert-pem", "KEY": "key-pem"}

	tests := []struct {
		name string
		tls  string
		// plain is a listener without protocols, withH2 one with h2, withH2C one with h2c
		plain, withH2, withH2C outcome
	}{
		{
			name: "no tls block", tls: "",
			plain: src(srcCleartext), withH2: src(srcSelfSigned), withH2C: src(srcCleartext),
		},
		{
			name: "empty tls block is https with a generated certificate", tls: ", tls: {}",
			plain: src(srcSelfSigned), withH2: src(srcSelfSigned), withH2C: fails("protocols[1]"),
		},
		{
			name: "selfSigned asked for", tls: ", tls: {selfSigned: {}}",
			plain: src(srcSelfSigned), withH2: src(srcSelfSigned), withH2C: fails("protocols[1]"),
		},
		{
			name: "selfSigned with hosts", tls: ", tls: {selfSigned: {hosts: [relay.internal, 10.0.0.7]}}",
			plain: src(srcSelfSigned), withH2: src(srcSelfSigned), withH2C: fails("protocols[1]"),
		},
		{
			name: "files pair", tls: ", tls: {" + pair + "}",
			plain: src(srcFiles), withH2: src(srcFiles), withH2C: fails("protocols[1]"),
		},
		{
			name: "certFile alone", tls: ", tls: {certFile: /c.pem}",
			plain: fails(apiTLS + ".keyFile"), withH2: fails(apiTLS + ".keyFile"), withH2C: fails(apiTLS + ".keyFile"),
		},
		{
			name: "keyFile alone",
			tls:  ", tls: {keyFile: /k.pem}",
			plain: fails(
				apiTLS + ".certFile",
			),
			withH2:  fails(apiTLS + ".certFile"),
			withH2C: fails(apiTLS + ".certFile"),
		},
		{
			name: "cert and key references", tls: ", tls: {" + refs + "}",
			plain: src(srcEnv), withH2: src(srcEnv), withH2C: fails("protocols[1]"),
		},
		{
			name: "cert reference alone", tls: ", tls: {cert: {fromEnv: CERT}}",
			plain: fails(apiTLS + ".key"), withH2: fails(apiTLS + ".key"), withH2C: fails(apiTLS + ".key"),
		},
		{
			name: "key reference alone", tls: ", tls: {key: {fromEnv: KEY}}",
			plain: fails(apiTLS + ".cert"), withH2: fails(apiTLS + ".cert"), withH2C: fails(apiTLS + ".cert"),
		},
		{
			name: "files and references", tls: ", tls: {" + pair + ", " + refs + "}",
			plain: fails(apiTLS), withH2: fails(apiTLS), withH2C: fails(apiTLS),
		},
		{
			name: "selfSigned with a files pair", tls: ", tls: {" + pair + ", selfSigned: {}}",
			plain: fails(apiTLS + ".selfSigned"), withH2: fails(apiTLS + ".selfSigned"),
			withH2C: fails(apiTLS + ".selfSigned"),
		},
		{
			name: "selfSigned with references", tls: ", tls: {" + refs + ", selfSigned: {}}",
			plain: fails(apiTLS + ".selfSigned"), withH2: fails(apiTLS + ".selfSigned"),
			withH2C: fails(apiTLS + ".selfSigned"),
		},
		{
			name:  "cert from a file reference is read once: certFile reloads, so it is refused",
			tls:   ", tls: {cert: {fromFile: /c.pem}, key: {fromFile: /k.pem}}",
			plain: fails(apiTLS + ".cert"), withH2: fails(apiTLS + ".cert"), withH2C: fails(apiTLS + ".cert"),
		},
	}

	for _, tt := range tests {
		for _, variant := range []struct {
			name      string
			protocols string
			want      outcome
		}{
			{"no protocols", "", tt.plain},
			{"h2", ", protocols: [http1, h2]", tt.withH2},
			{"h2c", ", protocols: [http1, h2c]", tt.withH2C},
		} {
			t.Run(tt.name+"/"+variant.name, func(t *testing.T) {
				t.Parallel()

				got, err := sourceOf(t, head+variant.protocols+tt.tls+"}\n", env)

				if variant.want.wantErr != "" {
					require.Error(t, err)
					assert.Contains(t, err.Error(), variant.want.wantErr)
					assert.NotContains(t, err.Error(), "key-pem")
					assert.Empty(t, got)

					return
				}

				require.NoError(t, err)
				assert.Equal(t, variant.want.source, got)
			})
		}
	}
}
