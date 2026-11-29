package corehttp_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/corehttp"
)

// A secret that resolves to nothing is a startup error that names the key and the variable, and never turns the
// listener into a self-signed one.
func TestListenerTLS_emptySecrets(t *testing.T) {
	t.Parallel()

	const doc = "version: 2\nserver:\n  listeners:\n    - {name: api, address: \"127.0.0.1:1031\", " +
		"tls: {cert: {fromEnv: CERT}, key: {fromEnv: KEY}}}\n"

	tests := []struct {
		name     string
		wantKey  string
		certText string
		keyText  string
	}{
		{name: "empty cert", wantKey: "cert", certText: "", keyText: "k"},
		{name: "empty key", wantKey: "key", certText: "c", keyText: ""},
		{name: "white space only cert", wantKey: "cert", certText: " \t\n", keyText: "k"},
		{name: "white space only key", wantKey: "key", certText: "c", keyText: "\n\n "},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := map[string]string{"CERT": tt.certText, "KEY": tt.keyText}
			opts := bootstrap.LoadOptions{LookupEnv: func(name string) (string, bool) {
				v, ok := env[name]

				return v, ok
			}}

			cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
			require.NoError(t, err)

			_, err = corehttp.SettingsWithSecrets(cfg, "v", opts)
			require.ErrorIs(t, err, corehttp.ErrEmptyPEM)
			require.ErrorContains(t, err, "tls: "+tt.wantKey+": ")
			require.ErrorContains(t, err, "environment variable "+strings.ToUpper(tt.wantKey)+" is empty")
		})
	}
}
